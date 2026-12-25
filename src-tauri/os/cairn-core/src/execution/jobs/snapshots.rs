use super::*;
use cairn_config::library::LibraryRoots;
use cairn_session::agent_process::stream::TranscriptJson;

use crate::config::skills::{verify_job_skill_pins, VerifiedSkillPin};

#[derive(Default)]
pub(crate) struct JobPromptPins {
    pub skills: Vec<VerifiedSkillPin>,
    pub owner_sections: Option<String>,
    pub neutral_owner_body: Option<String>,
}

pub(crate) async fn job_prompt_pins(
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
) -> Result<JobPromptPins, String> {
    use cairn_core_base::storage::{DbError, RowExt};
    let job_id = job_id.to_owned();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            use cairn_domain::{ResolvedExecution, TaskSkillSelection};
            let mut rows = conn
                .query(
                    "SELECT j.execution_id, j.recipe_node_id, e.requested, e.resolved, j.parent_job_id
                   FROM jobs j JOIN executions e ON e.id = j.execution_id
                  WHERE j.id = ?1",
                    [job_id.as_str()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(JobPromptPins::default());
            };
            let (execution, Some(node)) = (row.text(0)?, row.opt_text(1)?) else {
                return Ok(JobPromptPins::default());
            };
            let delegated = row.opt_text(4)?.is_some();
            let resolved = cairn_db::execution_provenance::decode(
                row.opt_text(2)?.as_deref(),
                row.opt_text(3)?.as_deref(),
            )?.map(|provenance| provenance.resolved);
            if !delegated && !matches!(resolved, Some(ResolvedExecution::Declarative { .. })) {
                return Ok(JobPromptPins::default());
            }
            let snapshot = cairn_workflow::inputs::load_execution_snapshot_conn(conn, &execution)
                .await?;
            if delegated && snapshot.as_ref().is_none_or(|snapshot| !snapshot.task_skills.contains_key(&node)) {
                let packet = cairn_workflow::delegated_packets::find_by_node(conn, &execution, &node).await?;
                if packet.is_some_and(|packet| matches!(
                    packet.task_skills,
                    TaskSkillSelection::InheritExecution | TaskSkillSelection::Explicit { .. }
                )) {
                    return Err(DbError::Row("Missing materialized task skill selection".into()));
                }
            }
            let Some(snapshot) = snapshot else {
                if delegated && !matches!(resolved, Some(ResolvedExecution::Declarative { .. })) {
                    return Ok(JobPromptPins::default());
                }
                return Err(DbError::Row("Missing execution snapshot for pinned skills".into()));
            };
            let execution_pins = match &resolved {
                Some(ResolvedExecution::Declarative { skills_pinned, .. }) => Some(skills_pinned),
                _ => None,
            };
            if delegated {
                let skills = match snapshot.task_skills.get(&node) {
                    Some(TaskSkillSelection::InheritExecution) => {
                        let pins = execution_pins.ok_or_else(|| DbError::Row(
                            "Task references missing execution skill pins".into()
                        ))?;
                        verify_job_skill_pins(pins.iter(), &snapshot.pinned_skill_packages)?
                    }
                    Some(TaskSkillSelection::Explicit { pins, packages }) => {
                        if pins.len() != packages.len() || pins.iter().any(|(name, pin)| name != &pin.name) {
                            return Err(DbError::Row("Invalid task skill pin map".into()));
                        }
                        verify_job_skill_pins(pins.values(), packages)?
                    }
                    _ => Vec::new(),
                };
                return Ok(JobPromptPins { skills, ..Default::default() });
            }
            let Some(ResolvedExecution::Declarative { skills_pinned, settings, .. }) = resolved else {
                return Ok(JobPromptPins::default());
            };
            let owner = snapshot.declarative_owner().ok_or_else(|| {
                DbError::Row("Declarative execution snapshot has no owner".into())
            })?;
            if owner != node {
                return Ok(JobPromptPins::default());
            }
            Ok(JobPromptPins {
                skills: verify_job_skill_pins(skills_pinned.iter(), &snapshot.pinned_skill_packages)?,
                owner_sections: Some(crate::orchestrator::session::declarative_owner_sections(
                    &snapshot, &node, &settings,
                )),
                neutral_owner_body: snapshot.neutral_owner_body,
            })
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn run_is_read_only(orch: &Orchestrator, run_id: &str) -> Result<bool, String> {
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, run_id)
        .await
        .map_err(|error| error.to_string())?;
    let scope = db
        .read(|conn| {
            let run_id = run_id.to_owned();
            Box::pin(async move {
                let mut rows = conn.query(
                "SELECT j.id, j.agent_config_id, j.project_id, j.execution_id, j.recipe_node_id
                 FROM runs r JOIN jobs j ON j.id = r.job_id WHERE r.id = ?1",
                [run_id],
            ).await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                let Some(agent_id) = row.opt_text(1)? else {
                    return Ok(None);
                };
                let project_id = row.text(2)?;
                let frozen = if let Some(execution_id) = row.opt_text(3)? {
                    let node_id = row.opt_text(4)?;
                    let packet = match node_id {
                        Some(node_id) => {
                            cairn_workflow::delegated_packets::find_by_node(
                                conn,
                                &execution_id,
                                &node_id,
                            )
                            .await?
                        }
                        None => {
                            cairn_workflow::delegated_packets::find_by_result_job(
                                conn,
                                &execution_id,
                                &row.text(0)?,
                            )
                            .await?
                        }
                    };
                    match packet {
                        Some(packet) => packet.read_only,
                        None => load_execution_snapshot_conn(conn, &execution_id)
                            .await?
                            .and_then(|snapshot| {
                                snapshot
                                    .agents
                                    .get(&agent_id)
                                    .and_then(|agent| agent.read_only)
                            }),
                    }
                } else {
                    None
                };
                Ok(Some((project_id, agent_id, frozen)))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let Some((project_id, agent_id, frozen)) = scope else {
        return Ok(false);
    };
    if let Some(read_only) = frozen {
        return Ok(read_only);
    }
    let library =
        crate::config::library_roots::load(&db, &orch.config_dir, Some(&project_id)).await?;
    let mut by_id = std::collections::BTreeMap::new();
    for result in config_agents::list_agents(&library).unwrap_or_default() {
        if let ConfigResult::Ok(agent) = result {
            by_id.entry(agent.id.clone()).or_insert(agent.read_only);
        }
    }
    Ok(by_id.get(&agent_id).copied().unwrap_or_else(|| {
        let mut matches = by_id
            .iter()
            .filter(|(id, _)| id.eq_ignore_ascii_case(&agent_id));
        matches
            .next()
            .is_some_and(|(_, read_only)| *read_only && matches.next().is_none())
    }))
}

pub(super) struct AgentSnapshotData {
    pub(super) agent: Option<AgentConfig>,
}

pub(crate) fn store_queued_event_with_turn(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    message: &crate::messages::queued::QueuedMessage,
    now: i32,
    turn_id: Option<&str>,
) -> Result<String, String> {
    let mut event = queued_transcript_event(session_id, message);
    if let Some(raw) = event.raw.as_mut().filter(|_| turn_id.is_some()) {
        raw["continuation_queue_claim"] = serde_json::json!(true);
    }
    store_transcript_event_with_turn(
        orch,
        run_id,
        session_id,
        now,
        turn_id,
        event,
        Carries::Nothing,
    )
}

#[cfg(feature = "test-utils")]
pub fn deliver_queued_messages_for_test(
    orch: &Orchestrator,
    job_id: &str,
    run_id: &str,
    session_id: &str,
) -> Result<(), String> {
    let now = chrono::Utc::now().timestamp() as i32;
    for message in crate::messages::queued::claim_all_for_job(&orch.db.local, job_id)? {
        store_queued_event_with_turn(orch, run_id, session_id, &message, now, None)?;
    }
    Ok(())
}

pub(crate) fn queued_transcript_event(
    session_id: &str,
    message: &crate::messages::queued::QueuedMessage,
) -> TranscriptEvent {
    let mut event = queued_user_transcript_event(session_id, &message.id, &message.content);
    if !message.speaks_for_operator() {
        event.event_type = crate::transcripts::RELAYED_EVENT_TYPE.to_string();
        event.content = Some(message.render());
        event.raw = Some(serde_json::json!({
            crate::transcripts::RELAYED_INPUT_KEY: true,
            "queued_message_id": message.id,
            "kind": message.kind,
            "resolution": message.resolution,
        }));
        if message.is_operator_message() {
            if let Some(raw) = event.raw.as_mut() {
                raw["sender_name"] = serde_json::json!("system");
            }
        }
    }
    event
}

pub(crate) fn queued_user_transcript_event(
    session_id: &str,
    queued_message_id: &str,
    content: &str,
) -> TranscriptEvent {
    TranscriptEvent {
        event_type: "user".to_string(),
        session_id: Some(session_id.to_string()),
        parent_tool_use_id: None,
        content: Some(content.to_string()),
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: None,
        tool_result: None,
        is_error: false,
        thinking_ms: None,
        queued_message_id: Some(queued_message_id.to_string()),
        raw: Some(serde_json::json!({ "queued_message_id": queued_message_id })),
    }
}

pub(super) async fn load_thread_seed_policy(
    db: Arc<LocalDb>,
    execution_id: String,
    agent_config_id: String,
) -> Option<(i32, i32)> {
    db.read(|conn| {
        let execution_id = execution_id.clone();
        let agent_config_id = agent_config_id.clone();
        Box::pin(async move {
            let snapshot = load_execution_snapshot_conn(conn, &execution_id).await?;
            Ok(snapshot.and_then(|snapshot| {
                snapshot.agents.get(&agent_config_id).and_then(|agent| {
                    agent.seed_budget_tokens.or(agent.seed_eras).map(|_| {
                        (
                            agent.seed_budget_tokens.unwrap_or(0),
                            agent.seed_eras.unwrap_or(-1),
                        )
                    })
                })
            }))
        })
    })
    .await
    .ok()
    .flatten()
}

pub(super) async fn load_agent_snapshot_data(
    db: Arc<LocalDb>,
    execution_id: String,
    agent_config_id: String,
) -> Result<AgentSnapshotData, String> {
    db.read(|conn| {
        let execution_id = execution_id.clone();
        let agent_config_id = agent_config_id.clone();
        Box::pin(async move {
            let snapshot = load_execution_snapshot_conn(conn, &execution_id).await?;
            let Some(snapshot) = snapshot else {
                return Ok(AgentSnapshotData { agent: None });
            };
            let agent = snapshot
                .agents
                .get(&agent_config_id)
                .map(|agent: &AgentSnapshot| AgentConfig {
                    classification: cairn_domain::AgentClassification::from_id(&agent.id),
                    read_only: agent.read_only.unwrap_or_default(),
                    id: agent.id.clone(),
                    name: agent.name.clone(),
                    description: agent.description.clone(),
                    prompt: agent.prompt.clone(),
                    models: agent.models.clone(),
                    workspace_id: None,
                    project_id: None,
                    created_at: snapshot.created_at as i32,
                    updated_at: snapshot.created_at as i32,
                    skills: agent.skills.clone(),
                    fence: agent.fence,
                    icon: None,
                    selection: agent.selection.clone(),
                    extras: agent.extras.clone(),
                });
            Ok(AgentSnapshotData { agent })
        })
    })
    .await
    .map_err(|e| db_error("Failed to load execution snapshot", e))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum SnapshotFreshness {
    Tracking,
    Frozen,
}

impl SnapshotFreshness {
    #[doc(hidden)]
    pub fn for_job(job: &DbJob) -> Self {
        match crate::threads::owner_of_job(job) {
            crate::threads::JobOwner::Thread => SnapshotFreshness::Tracking,
            crate::threads::JobOwner::Issue | crate::threads::JobOwner::Unknown => {
                SnapshotFreshness::Frozen
            }
        }
    }
}

// WHY: Fence and sandbox resolution already traverse run, job, execution and snapshot; seed that path for standing threads too.
#[doc(hidden)]
pub async fn ensure_host_agent_snapshot(
    orch: &Orchestrator,
    job: &DbJob,
    freshness: SnapshotFreshness,
) -> Result<Option<String>, String> {
    let Some(execution_id) = job.execution_id.clone() else {
        return create_host_execution(orch, job, job.agent_config_id.as_deref(), None)
            .await
            .map(Some);
    };
    let Some(agent_config_id) = job.agent_config_id.as_deref() else {
        return Ok(Some(execution_id));
    };
    ensure_execution_agent_snapshot(
        orch,
        &execution_id,
        agent_config_id,
        job.model.as_deref(),
        &job.project_id,
        freshness,
    )
    .await?;
    Ok(Some(execution_id))
}

pub(crate) async fn ensure_execution_agent_snapshot(
    orch: &Orchestrator,
    execution_id: &str,
    agent_config_id: &str,
    job_model: Option<&str>,
    project_id: &str,
    freshness: SnapshotFreshness,
) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id)
        .await
        .map_err(|e| e.to_string())?;
    // WHY: Share the execution lock with snapshot packet writers so the edit cannot overwrite their additions.
    let lock = orch.execution_lock(execution_id);
    let _guard = lock.lock().await;

    let loaded = db
        .read({
            let execution_id = execution_id.to_string();
            move |conn| {
                let execution_id = execution_id.clone();
                Box::pin(async move { load_execution_snapshot_conn(conn, &execution_id).await })
            }
        })
        .await
        .map_err(|e| db_error("Failed to load execution snapshot", e))?;
    let Some(mut snapshot) = loaded else {
        return Ok(());
    };

    let stored = snapshot.agents.get(agent_config_id).cloned();
    let refresh = match &stored {
        None => true,
        Some(_) => freshness == SnapshotFreshness::Tracking,
    };
    if !refresh {
        return Ok(());
    }

    // WHY: Reload the job model under the lock rather than replacing a newer pin with the pre-lock value.
    let current_model = if freshness == SnapshotFreshness::Tracking {
        db.query_opt_text(
            "SELECT model FROM jobs WHERE execution_id = ?1 AND agent_config_id = ?2 AND thread_id IS NOT NULL AND parent_job_id IS NULL LIMIT 1",
            (execution_id.to_string(), agent_config_id.to_string()),
        ).await.map_err(|error| db_error("Failed to read tracking host model", error))?
    } else {
        None
    };
    let job_model = current_model.as_deref().or(job_model);

    // WHY: An existing snapshot can survive a temporary config read failure; a missing snapshot cannot supply launch policy.
    let resolution = orch
        .library_roots_async(Some(project_id))
        .await
        .and_then(|roots| {
            let agent = resolve_host_agent(
                &roots,
                agent_config_id,
                job_model,
                stored.as_ref().and_then(|agent| agent.selection.as_ref()),
            )?;
            Ok((roots, agent))
        });
    let (roots, mut resolved) = match resolution {
        Ok(resolved) => resolved,
        Err(error) if stored.is_some() => {
            log::warn!(
                "Keeping the stored snapshot for agent '{agent_config_id}' on execution {execution_id}: {error}"
            );
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    if let Some(stored) = &stored {
        carry_edited_fields(stored, &mut resolved)?;
    }
    if stored
        .as_ref()
        .is_some_and(|stored| agent_snapshots_match(stored, &resolved))
    {
        return Ok(());
    }

    for (skill_id, skill) in host_skill_snapshots(&roots, &resolved) {
        snapshot.skills.entry(skill_id).or_insert(skill);
    }
    snapshot
        .agents
        .insert(agent_config_id.to_string(), resolved);
    cairn_core_base::storage::skill_prompts::share_skill_prompts(&db, &mut snapshot)
        .await
        .map_err(|e| db_error("Failed to store skill prompts", e))?;
    let snapshot_json = snapshot.to_json()?;
    write_execution_snapshot(&db, execution_id, snapshot_json).await
}

pub async fn ensure_job_agent_snapshot(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<Option<String>, String> {
    let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|e| e.to_string())?;
    let job = load_job(owning, job_id.to_string(), "Job not found").await?;
    let freshness = SnapshotFreshness::for_job(&job);
    ensure_host_agent_snapshot(orch, &job, freshness).await
}

pub(crate) async fn seat_job_selection(
    orch: &Orchestrator,
    job_id: &str,
    selection: &crate::models::ModelSelection,
) -> Result<String, String> {
    let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|e| e.to_string())?;
    let mut job = load_job(owning.clone(), job_id.to_string(), "Job not found").await?;
    job.model = Some(selection.model.to_string());
    let execution_id =
        create_host_execution(orch, &job, job.agent_config_id.as_deref(), Some(selection)).await?;
    let agent_id = job
        .agent_config_id
        .as_deref()
        .ok_or("the job has no agent to pin")?;
    ensure_execution_agent_snapshot(
        orch,
        &execution_id,
        agent_id,
        job.model.as_deref(),
        &job.project_id,
        SnapshotFreshness::for_job(&job),
    )
    .await?;
    let lock = orch.execution_lock(&execution_id);
    let _guard = lock.lock().await;
    let selection = selection.clone();
    let job_id = job_id.to_string();
    let agent_id = agent_id.to_string();
    let host_id = execution_id.clone();
    owning
        .write(move |conn| {
            let selection = selection.clone();
            let job_id = job_id.clone();
            let agent_id = agent_id.clone();
            let host_id = host_id.clone();
            Box::pin(async move {
                seat_job_selection_conn(conn, &host_id, &job_id, &agent_id, &selection).await
            })
        })
        .await
        .map_err(|error| db_error("Failed to seat job selection", error))?;
    Ok(execution_id)
}

pub(crate) async fn seat_job_selection_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    execution_id: &str,
    job_id: &str,
    agent_id: &str,
    selection: &crate::models::ModelSelection,
) -> cairn_core_base::storage::DbResult<()> {
    let mut snapshot = load_execution_snapshot_conn(conn, execution_id)
        .await?
        .ok_or_else(|| cairn_core_base::storage::DbError::Row("the host has no snapshot".into()))?;
    let agent = snapshot.agents.get_mut(agent_id).ok_or_else(|| {
        cairn_core_base::storage::DbError::Row("the host has no job agent".into())
    })?;
    agent.selection = Some(selection.clone());
    let json = snapshot
        .to_json()
        .map_err(cairn_core_base::storage::DbError::Row)?;
    conn.execute(
        "UPDATE executions SET snapshot = ?1 WHERE id = ?2",
        (json, execution_id),
    )
    .await?;
    conn.execute(
        "UPDATE jobs SET model = ?1, updated_at = ?2 WHERE id = ?3",
        (
            selection.model.to_string(),
            chrono::Utc::now().timestamp(),
            job_id,
        ),
    )
    .await?;
    Ok(())
}

#[derive(Debug, Clone)]
pub(crate) struct PreparedHost {
    snapshot: ExecutionSnapshot,
    agent_id: String,
    selection: crate::models::ModelSelection,
}

pub(crate) async fn prepare_thread_host(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    agent_id: &str,
    selection: &crate::models::ModelSelection,
) -> Result<PreparedHost, String> {
    let roots = orch.library_roots_async(Some(project_id)).await?;
    let agent = resolve_host_agent(
        &roots,
        agent_id,
        Some(selection.model.as_str()),
        Some(selection),
    )?;
    let skills = host_skill_snapshots(&roots, &agent);
    let mut agents = HashMap::new();
    agents.insert(agent_id.to_string(), agent);
    let now = chrono::Utc::now().timestamp();
    let mut snapshot = ExecutionSnapshot {
        contribution: None,
        cut: None,
        adopted_branch: None,
        provenance: None,
        neutral_owner_body: None,
        pinned_skill_packages: Default::default(),
        launch_adjustments: Vec::new(),
        task_skills: Default::default(),
        continuity: Default::default(),
        recipe: crate::models::RecipeSnapshot {
            id: String::new(),
            name: "Session Host".to_string(),
            description: Some("Passive host execution for a job that owns no recipe".to_string()),
            trigger: crate::models::RecipeTrigger::Manual,
            nodes: vec![],
            edges: vec![],
        },
        agents,
        skills,
        trigger_context: crate::models::TriggerContext {
            issue_id: None,
            project_id: project_id.to_string(),
            trigger_type: crate::models::TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
        inline_delegated_packets: vec![],
        branch_target: Default::default(),
        created_at: now,
    };
    cairn_core_base::storage::skill_prompts::share_skill_prompts(db, &mut snapshot)
        .await
        .map_err(|e| db_error("Failed to store skill prompts", e))?;
    Ok(PreparedHost {
        snapshot,
        agent_id: agent_id.to_string(),
        selection: selection.clone(),
    })
}

pub(crate) async fn install_prepared_host_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    host: &PreparedHost,
    job_id: &str,
    project_id: &str,
) -> cairn_core_base::storage::DbResult<String> {
    let mut snapshot = host.snapshot.clone();
    snapshot.recipe.id = format!("host-{job_id}");
    let json = snapshot
        .to_json()
        .map_err(cairn_core_base::storage::DbError::Row)?;
    let execution_id = ids::mint_child(job_id);
    conn.execute(
        "INSERT INTO executions (
            id, recipe_id, issue_id, project_id, status, started_at,
            completed_at, snapshot, seq, initiator_sub, initiator_org_id, triggered_by
         ) VALUES (?1, ?2, NULL, ?3, 'running', ?4, NULL, ?5, NULL, NULL, NULL, 'manual')",
        (
            execution_id.as_str(),
            snapshot.recipe.id.as_str(),
            project_id,
            snapshot.created_at as i32,
            json.as_str(),
        ),
    )
    .await?;
    conn.execute(
        "UPDATE jobs SET execution_id = ?1 WHERE id = ?2",
        (execution_id.as_str(), job_id),
    )
    .await?;
    seat_job_selection_conn(conn, &execution_id, job_id, &host.agent_id, &host.selection).await?;
    Ok(execution_id)
}

async fn create_host_execution(
    orch: &Orchestrator,
    job: &DbJob,
    agent_config_id: Option<&str>,
    carried: Option<&crate::models::ModelSelection>,
) -> Result<String, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &job.id)
        .await
        .map_err(|e| e.to_string())?;
    if let Some(existing) = db
        .query_opt_text(
            "SELECT execution_id FROM jobs WHERE id = ?1",
            params![job.id.as_str()],
        )
        .await
        .map_err(|e| db_error("Failed to load job execution context", e))?
    {
        return Ok(existing);
    }

    let mut agents = HashMap::new();
    let mut skills = HashMap::new();
    if let Some(agent_config_id) = agent_config_id {
        let roots = orch.library_roots_async(Some(&job.project_id)).await?;
        let agent = resolve_host_agent(&roots, agent_config_id, job.model.as_deref(), carried)?;
        skills = host_skill_snapshots(&roots, &agent);
        agents.insert(agent_config_id.to_string(), agent);
    }
    let now = chrono::Utc::now().timestamp();
    let mut snapshot = ExecutionSnapshot {
        contribution: None,
        cut: None,
        adopted_branch: None,
        provenance: None,
        neutral_owner_body: None,
        pinned_skill_packages: Default::default(),
        launch_adjustments: Vec::new(),
        task_skills: Default::default(),
        continuity: Default::default(),
        recipe: crate::models::RecipeSnapshot {
            id: format!("host-{}", job.id),
            name: "Session Host".to_string(),
            description: Some("Passive host execution for a job that owns no recipe".to_string()),
            trigger: crate::models::RecipeTrigger::Manual,
            nodes: vec![],
            edges: vec![],
        },
        agents,
        skills,
        trigger_context: crate::models::TriggerContext {
            issue_id: job.issue_id.clone(),
            project_id: job.project_id.clone(),
            trigger_type: crate::models::TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
        inline_delegated_packets: vec![],
        branch_target: Default::default(),
        created_at: now,
    };
    cairn_core_base::storage::skill_prompts::share_skill_prompts(&db, &mut snapshot)
        .await
        .map_err(|e| db_error("Failed to store skill prompts", e))?;
    let snapshot_json = snapshot.to_json()?;

    let seq = match job.issue_id.as_deref() {
        Some(issue_id) => Some(next_execution_seq(&db, issue_id).await?),
        None => None,
    };
    let execution_id = ids::mint_child(&job.id);
    insert_host_execution(
        &db,
        &execution_id,
        &snapshot.recipe.id,
        job,
        now as i32,
        snapshot_json,
        seq,
    )
    .await?;
    Ok(execution_id)
}

// WHY: A bare model ID need not identify its provider; preserve the carried selection.
fn resolve_host_agent(
    roots: &LibraryRoots,
    agent_config_id: &str,
    job_model: Option<&str>,
    carried: Option<&crate::models::ModelSelection>,
) -> Result<AgentSnapshot, String> {
    let file_agent = config_agents::get_agent(roots, agent_config_id)
        .map_err(|e| format!("Failed to load agent config '{agent_config_id}': {e}"))?
        .ok_or_else(|| format!("Agent config '{agent_config_id}' not found"))?;
    let mut snapshot = file_agent.snapshot();
    if let Some(model) = job_model {
        let names_job_model =
            |selection: &&crate::models::ModelSelection| selection.model.as_str() == model;
        let speaker = carried
            .filter(names_job_model)
            .or(snapshot.selection.as_ref().filter(names_job_model))
            .cloned();
        snapshot.selection = super::node_selection::pinned(job_model, speaker.as_ref());
    }
    Ok(snapshot)
}

// WHY: The snapshot skills map is display-only; copying every skill prompt would amplify tracking refresh writes.
fn host_skill_snapshots(
    roots: &LibraryRoots,
    agent: &AgentSnapshot,
) -> HashMap<String, crate::models::SkillSnapshot> {
    let mut out = HashMap::new();
    let Some(skill_ids) = agent.skills.as_ref().filter(|ids| !ids.is_empty()) else {
        return out;
    };
    let Ok(file_skills) = crate::config::skills::list_skills(roots) else {
        return out;
    };
    for result in file_skills {
        let ConfigResult::Ok(skill) = result else {
            continue;
        };
        if !skill_ids.iter().any(|id| id == &skill.id) {
            continue;
        }
        out.entry(skill.id.clone())
            .or_insert(crate::models::SkillSnapshot {
                id: skill.id,
                name: skill.name,
                description: skill.description,
                prompt: crate::models::SkillPrompt::inline(skill.prompt),
                allowed_tools: skill.allowed_tools,
            });
    }
    out
}

fn carry_edited_fields(stored: &AgentSnapshot, resolved: &mut AgentSnapshot) -> Result<(), String> {
    let stored_fields = serde_json::to_value(stored).map_err(|e| e.to_string())?;
    let mut fresh = serde_json::to_value(&*resolved).map_err(|e| e.to_string())?;
    let fields = fresh
        .as_object_mut()
        .ok_or("Agent snapshot is not an object")?;
    for key in &stored.edited_keys {
        match stored_fields.get(key) {
            Some(value) => {
                fields.insert(key.clone(), value.clone());
            }
            None => {
                fields.remove(key);
            }
        }
    }
    *resolved = serde_json::from_value(fresh).map_err(|e| e.to_string())?;
    resolved.read_only = stored.read_only;
    resolved.edited_keys = stored.edited_keys.clone();
    Ok(())
}

fn agent_snapshots_match(stored: &AgentSnapshot, resolved: &AgentSnapshot) -> bool {
    match (serde_json::to_value(stored), serde_json::to_value(resolved)) {
        (Ok(stored), Ok(resolved)) => stored == resolved,
        _ => false,
    }
}

async fn next_execution_seq(db: &LocalDb, issue_id: &str) -> Result<i32, String> {
    let issue_id = issue_id.to_string();
    let max = db
        .read(move |conn| {
            let issue_id = issue_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT MAX(seq) FROM executions WHERE issue_id = ?1",
                        params![issue_id.as_str()],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => row.opt_i64(0),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|e| db_error("Failed to resolve next execution seq", e))?;
    Ok(max.map(|value| value as i32 + 1).unwrap_or(1))
}

async fn insert_host_execution(
    db: &LocalDb,
    execution_id: &str,
    recipe_id: &str,
    job: &DbJob,
    now: i32,
    snapshot_json: String,
    seq: Option<i32>,
) -> Result<String, String> {
    let execution_id = execution_id.to_string();
    let recipe_id = recipe_id.to_string();
    let issue_id = job.issue_id.clone();
    let project_id = job.issue_id.is_none().then(|| job.project_id.clone());
    let job_id = job.id.clone();
    db.write(move |conn| {
        let execution_id = execution_id.clone();
        let recipe_id = recipe_id.clone();
        let issue_id = issue_id.clone();
        let project_id = project_id.clone();
        let job_id = job_id.clone();
        let snapshot_json = snapshot_json.clone();
        Box::pin(async move {
            conn.execute(
                "
                INSERT INTO executions (
                    id, recipe_id, issue_id, project_id, status, started_at,
                    completed_at, snapshot, seq, initiator_sub,
                    initiator_org_id, triggered_by
                )
                VALUES (?1, ?2, ?3, ?4, 'running', ?5, NULL, ?6, ?7, NULL, NULL, 'manual')
                ",
                (
                    execution_id.as_str(),
                    recipe_id.as_str(),
                    issue_id.as_deref(),
                    project_id.as_deref(),
                    now,
                    snapshot_json.as_str(),
                    seq,
                ),
            )
            .await?;
            conn.execute(
                "UPDATE jobs SET execution_id = ?1 WHERE id = ?2",
                (execution_id.as_str(), job_id.as_str()),
            )
            .await?;
            Ok(execution_id)
        })
    })
    .await
    .map_err(|e| db_error("Failed to create host execution", e))
}

async fn write_execution_snapshot(
    db: &LocalDb,
    execution_id: &str,
    snapshot_json: String,
) -> Result<(), String> {
    let execution_id = execution_id.to_string();
    db.write(move |conn| {
        let execution_id = execution_id.clone();
        let snapshot_json = snapshot_json.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE executions SET snapshot = ?1 WHERE id = ?2",
                (snapshot_json.as_str(), execution_id.as_str()),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|e| db_error("Failed to persist host execution snapshot", e))
}

pub(super) enum Carries<'a> {
    Nothing,
    Pushes(&'a [crate::orchestrator::attention_push::PushReceipt]),
    ThreadMessage(&'a str),
    Reporter(&'a str),
    Relayed {
        speaker: super::speech::Speaker,
        thread_message_id: Option<&'a str>,
    },
}

pub(super) fn store_transcript_event_with_turn(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    now: i32,
    turn_id: Option<&str>,
    transcript_event: TranscriptEvent,
    carries: Carries<'_>,
) -> Result<String, String> {
    let event_id = ids::mint_child(run_id);
    let event_type = transcript_event.event_type.clone();
    let event_data = transcript_event.observed().to_event_json();
    let turn_id = turn_id.map(str::to_string);

    let event = EventInsert {
        selected_model: None,
        id: event_id.clone(),
        run_id: run_id.to_string(),
        session_id: Some(session_id.to_string()),
        timestamp: now,
        event_type: event_type.clone(),
        data: event_data.clone(),
        parent_tool_use_id: None,
        created_at: now,
        input_tokens: None,
        cache_read_tokens: None,
        cache_create_tokens: None,
        output_tokens: None,
        thinking_tokens: None,
        turn_id: turn_id.clone(),
        cost_usd: None,
    };
    let owning = cairn_core_base::storage::run_db_blocking({
        let dbs = orch.db.clone();
        let run_id = run_id.to_string();
        move || async move {
            cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    let pushes = match carries {
        Carries::Pushes(pushes) if !pushes.is_empty() => {
            insert_event_stamping_pushes(owning, event, pushes.to_vec())?;
            pushes
        }
        Carries::ThreadMessage(message_id)
        | Carries::Relayed {
            thread_message_id: Some(message_id),
            ..
        } => {
            crate::transcripts::stream_store::insert_event_recording_thread_input(
                owning,
                event,
                message_id.to_string(),
            )?;
            &[]
        }
        Carries::Nothing | Carries::Reporter(_) | Carries::Pushes(_) | Carries::Relayed { .. } => {
            insert_event(owning, event)?;
            &[]
        }
    };

    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::event_db_change_for_run(
            orch.db.local.clone(),
            run_id,
            Some(session_id),
            "insert",
        ),
    );

    if !pushes.is_empty() {
        if let Err(error) = cairn_core_base::storage::run_db_blocking({
            let db = orch.db.local.clone();
            let ids: Vec<String> = pushes.iter().map(|push| push.id.clone()).collect();
            let event_id = event_id.clone();
            move || async move {
                crate::orchestrator::conflict_wake::consumed(orch, &db, &ids, &event_id).await;
                Ok::<_, String>(())
            }
        }) {
            log::warn!("notify consumed conflict wake after event {event_id}: {error}");
        }
    }
    Ok(event_id)
}

pub(crate) fn store_user_event_with_turn(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    content: &str,
    now: i32,
    turn_id: Option<&str>,
) -> Result<(), String> {
    store_user_like_event_with_turn(
        orch,
        run_id,
        session_id,
        content,
        now,
        turn_id,
        "user",
        Carries::Nothing,
    )
}

pub(crate) fn store_thread_input_event_with_turn(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    content: &str,
    now: i32,
    turn_id: Option<&str>,
    message_id: &str,
) -> Result<(), String> {
    store_user_like_event_with_turn(
        orch,
        run_id,
        session_id,
        content,
        now,
        turn_id,
        "user",
        Carries::ThreadMessage(message_id),
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn store_relayed_event_with_turn(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    content: &str,
    now: i32,
    turn_id: Option<&str>,
    speaker: super::speech::Speaker,
    thread_message_id: Option<&str>,
) -> Result<(), String> {
    store_user_like_event_with_turn(
        orch,
        run_id,
        session_id,
        content,
        now,
        turn_id,
        crate::transcripts::RELAYED_EVENT_TYPE,
        Carries::Relayed {
            speaker,
            thread_message_id,
        },
    )
}

pub(crate) fn store_reporter_event_with_turn(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    content: &str,
    now: i32,
    turn_id: Option<&str>,
    uri: &str,
) -> Result<(), String> {
    store_user_like_event_with_turn(
        orch,
        run_id,
        session_id,
        content,
        now,
        turn_id,
        "user",
        Carries::Reporter(uri),
    )
}

pub(crate) fn store_seed_event_with_turn(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    content: &str,
    now: i32,
    turn_id: Option<&str>,
) -> Result<(), String> {
    store_user_like_event_with_turn(
        orch,
        run_id,
        session_id,
        content,
        now,
        turn_id,
        "user:seed",
        Carries::Nothing,
    )
}

pub fn store_launch_event_with_turn(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    content: &str,
    now: i32,
    turn_id: Option<&str>,
) -> Result<String, String> {
    let transcript_event = TranscriptEvent {
        event_type: crate::transcripts::LAUNCH_EVENT_TYPE.to_string(),
        session_id: Some(session_id.to_string()),
        parent_tool_use_id: None,
        content: Some(content.to_string()),
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: None,
        tool_result: None,
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw: None,
    };
    store_transcript_event_with_turn(
        orch,
        run_id,
        session_id,
        now,
        turn_id,
        transcript_event,
        Carries::Nothing,
    )
}

pub(crate) fn store_launch_event(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    content: &str,
    now: i32,
) -> Result<(), String> {
    let current_turn = orch.process_state.get_current_turn_id(run_id);
    store_launch_event_with_turn(
        orch,
        run_id,
        session_id,
        content,
        now,
        current_turn.as_deref(),
    )
    .map(|_| ())
}

pub fn store_continuation_event_with_turn(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    content: &str,
    now: i32,
    turn_id: Option<&str>,
) -> Result<(), String> {
    store_user_like_event_with_turn(
        orch,
        run_id,
        session_id,
        content,
        now,
        turn_id,
        crate::transcripts::CONTINUATION_EVENT_TYPE,
        Carries::Nothing,
    )
}

#[allow(clippy::too_many_arguments)]
fn store_user_like_event_with_turn(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    content: &str,
    now: i32,
    turn_id: Option<&str>,
    event_type: &str,
    carries: Carries<'_>,
) -> Result<(), String> {
    let transcript_event = TranscriptEvent {
        event_type: event_type.to_string(),
        session_id: Some(session_id.to_string()),
        parent_tool_use_id: None,
        content: Some(content.to_string()),
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: None,
        tool_result: None,
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw: match &carries {
            Carries::Reporter(uri) => Some(serde_json::json!({"reporter_uri": uri})),
            Carries::Relayed { speaker, .. } => {
                let mut raw = serde_json::json!({
                    crate::transcripts::RELAYED_INPUT_KEY: true,
                });
                if *speaker == super::speech::Speaker::Cairn {
                    raw["sender_name"] = serde_json::json!("system");
                }
                Some(raw)
            }
            _ => None,
        },
    };
    store_transcript_event_with_turn(
        orch,
        run_id,
        session_id,
        now,
        turn_id,
        transcript_event,
        carries,
    )
    .map(|_| ())
}

#[allow(clippy::too_many_arguments)]
pub fn store_tool_result_event_with_turn(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    tool_use_id: &str,
    content: &str,
    is_error: bool,
    now: i32,
    turn_id: Option<&str>,
) -> Result<(), String> {
    store_tool_result_event_with_resolution(
        orch,
        run_id,
        session_id,
        tool_use_id,
        content,
        is_error,
        now,
        turn_id,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn store_blocking_write_result_with_resolution(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    tool_use_id: &str,
    blocking: crate::resource_support::blocking::BlockingResult,
    is_error: bool,
    now: i32,
    turn_id: Option<&str>,
    resolution: Option<&cairn_db::models::ResolutionReceipt>,
) -> Result<(), String> {
    let db = orch.db.local.clone();
    let (run, tool) = (run_id.to_string(), tool_use_id.to_string());
    let (shown, line) = cairn_core_base::storage::run_db_blocking(move || async move {
        let report =
            crate::callback::write_replay::complete_blocking_report(&db, &run, &tool, blocking)
                .await?;
        let shown = cairn_common::delivery::change_result_text(&report);
        let failed = is_error || shown.is_error;
        let line = crate::callback::calls::settle_resumed(&db, &run, &tool, &report, failed).await;
        Ok::<_, String>((shown, line))
    })?;
    let text = match line {
        Some(line) => format!("{}\n\n{line}", shown.text),
        None => shown.text,
    };
    store_tool_result_event_with_resolution(
        orch,
        run_id,
        session_id,
        tool_use_id,
        &text,
        is_error || shown.is_error,
        now,
        turn_id,
        resolution,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn store_tool_result_event_with_resolution(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    tool_use_id: &str,
    content: &str,
    is_error: bool,
    now: i32,
    turn_id: Option<&str>,
    resolution: Option<&cairn_db::models::ResolutionReceipt>,
) -> Result<(), String> {
    let transcript_event = TranscriptEvent {
        event_type: "tool_result".to_string(),
        session_id: Some(session_id.to_string()),
        parent_tool_use_id: None,
        content: None,
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: Some(tool_use_id.to_string()),
        tool_result: Some(content.to_string()),
        is_error,
        thinking_ms: None,
        queued_message_id: None,
        raw: resolution.map(|receipt| serde_json::json!({ "resolution": receipt })),
    };
    store_transcript_event_with_turn(
        orch,
        run_id,
        session_id,
        now,
        turn_id,
        transcript_event,
        Carries::Nothing,
    )
    .map(|_| ())
}

pub(crate) struct AttentionDelivery<'a> {
    pub content: &'a str,
    pub items: &'a serde_json::Value,
}

pub(crate) fn store_attention_push_event(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    delivery: AttentionDelivery<'_>,
    pushes: &[crate::orchestrator::attention_push::PushReceipt],
    now: i32,
    turn_id: Option<&str>,
) -> Result<String, String> {
    let AttentionDelivery {
        content,
        items: delivery_items,
    } = delivery;
    let transcript_event = TranscriptEvent {
        event_type: crate::orchestrator::attention_push::push_event_type(content).to_string(),
        session_id: Some(session_id.to_string()),
        parent_tool_use_id: None,
        content: Some(content.to_string()),
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: None,
        tool_result: None,
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw: Some(serde_json::json!({ "delivery_items": delivery_items,
            "attention_push_ids": pushes.iter().map(|push| &push.id).collect::<Vec<_>>() })),
    };
    store_transcript_event_with_turn(
        orch,
        run_id,
        session_id,
        now,
        turn_id,
        transcript_event,
        Carries::Pushes(pushes),
    )
}

#[cfg(test)]
mod host_snapshot_tests {
    use super::*;
    use crate::models::Fence;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{migrated_test_db, SearchIndex};
    use std::sync::Arc;

    #[test]
    fn named_parent_snapshot_keeps_only_authored_instructions_after_child_edits() {
        let temp = tempfile::tempdir().unwrap();
        let roots = LibraryRoots::workspace(temp.path());
        let write = |id, markdown| {
            let dir = temp.path().join("skills").join(id);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("SKILL.md"), markdown).unwrap();
        };
        write(
            "guide",
            "---\nname: guide\ndescription: Parent\n---\n\nAuthored parent instructions.",
        );
        write(
            "topic",
            "---\nname: topic\ndescription: Original\nmetadata:\n  parent: guide\n---\n\nChild instructions.",
        );
        let agent = serde_json::from_value(serde_json::json!({
            "id": "builder", "name": "Builder", "description": "",
            "prompt": "Build", "skills": ["guide"]
        }))
        .unwrap();
        let pinned = host_skill_snapshots(&roots, &agent);
        assert_eq!(pinned.len(), 1);
        assert_eq!(
            pinned["guide"].prompt,
            crate::models::SkillPrompt::inline("Authored parent instructions.")
        );

        write(
            "topic",
            "---\nname: topic\ndescription: Changed\nmetadata:\n  parent: guide\n---\n\nUpdated child instructions.",
        );
        let policy = crate::config::contextual_packages::ContextualPackagesConfig::default();
        let live = crate::config::skills::contextual_skill_groups(&roots, &policy).unwrap();
        assert_eq!(
            live.children("guide").next().unwrap().description,
            "Changed"
        );
        assert_eq!(
            serde_json::to_vec(&pinned["guide"]).unwrap(),
            serde_json::to_vec(&host_skill_snapshots(&roots, &agent)["guide"]).unwrap()
        );
    }

    fn thread_agent(prompt: &str) -> String {
        format!(
            "---\nname: Thread\ndescription: Holds an ongoing topic\ntools: mcp__cairn__read, mcp__cairn__run\nmodels: [lg]\nfence: allow\n---\n\n{prompt}\n"
        )
    }

    struct Fixture {
        _temp: tempfile::TempDir,
        db: Arc<LocalDb>,
        orch: Orchestrator,
        agents_dir: PathBuf,
    }

    impl Fixture {
        fn write_agent(&self, id: &str, markdown: &str) {
            std::fs::write(self.agents_dir.join(format!("{id}.md")), markdown).unwrap();
        }

        async fn job(&self, job_id: &str) -> DbJob {
            let job_id = job_id.to_string();
            self.db
                .read(move |conn| {
                    let job_id = job_id.clone();
                    Box::pin(async move { load_job_conn(conn, &job_id).await })
                })
                .await
                .unwrap()
                .unwrap()
        }

        async fn job_execution_id(&self, job_id: &str) -> Option<String> {
            self.db
                .query_opt_text(
                    "SELECT execution_id FROM jobs WHERE id = ?1",
                    params![job_id],
                )
                .await
                .unwrap()
        }

        async fn snapshot(&self, execution_id: &str) -> ExecutionSnapshot {
            let json = self
                .db
                .query_opt_text(
                    "SELECT snapshot FROM executions WHERE id = ?1",
                    params![execution_id],
                )
                .await
                .unwrap()
                .expect("execution has a snapshot");
            crate::config::snapshot_migrate::load(&json).unwrap()
        }

        async fn ensure(&self, job_id: &str, freshness: SnapshotFreshness) -> String {
            let job = self.job(job_id).await;
            ensure_host_agent_snapshot(&self.orch, &job, freshness)
                .await
                .unwrap()
                .expect("host execution")
        }
    }

    async fn fixture(name: &str) -> Fixture {
        let temp = tempfile::tempdir().unwrap();
        let config_dir = temp.path().join("config");
        let agents_dir = config_dir.join("agents");
        std::fs::create_dir_all(&agents_dir).unwrap();
        std::fs::write(
            agents_dir.join("thread.md"),
            thread_agent("Hold the topic."),
        )
        .unwrap();

        let db = Arc::new(migrated_test_db(name).await);
        let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(db.clone(), search)),
            Arc::new(TestServicesBuilder::new().build()),
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .build();

        db.execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'P', 'p', '/tmp/p', 1, 1)",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
             VALUES ('t', 'p', 'general', 'active', 1, 1)",
            (),
        )
        .await
        .unwrap();

        Fixture {
            _temp: temp,
            db,
            orch,
            agents_dir,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn restart_injects_the_original_skill_and_refuses_a_missing_or_corrupt_package() {
        use crate::config::skills::{capture_execution_skill, pinned_skill_for_job};
        use crate::models::{
            ExecutionProvenance, ExecutionSettings, ExecutionSource, RecipeDefinition,
            RecipeSnapshot, RequestedExecution, ResolvedExecution, TriggerContext, TriggerType,
        };

        let fx = fixture("execution-skill-restart.db").await;
        let config = &fx.orch.config_dir;
        let dir = config.join("skills/guide");
        std::fs::create_dir_all(dir.join("scripts")).unwrap();
        std::fs::create_dir_all(dir.join("references")).unwrap();
        let body = "---\nname: Guide\ndescription: Guide for the owner\n---\n\nOriginal";
        std::fs::write(dir.join("SKILL.md"), body).unwrap();
        std::fs::write(dir.join("scripts/check.sh"), "printf original").unwrap();
        std::fs::write(dir.join("references/guide.md"), "Original reference").unwrap();
        let (pin, package) = capture_execution_skill(
            &LibraryRoots::workspace(config),
            "guide",
            ExecutionSource::Preset,
        )
        .unwrap();
        let RecipeDefinition::Preset(preset) = RecipeDefinition::parse(
            "cairnVersion: 1\nname: Report\nexecution: {deliver: report, review: true, skills: [guide]}",
        )
        .unwrap() else {
            panic!("expected a preset");
        };
        let settings = ExecutionSettings::default()
            .resolve(&preset.execution)
            .unwrap();
        let recipe = preset.compile(&settings, None).unwrap();
        let mut snapshot = ExecutionSnapshot::new(
            RecipeSnapshot {
                id: "report".into(),
                name: recipe.name,
                description: recipe.description,
                trigger: recipe.trigger,
                nodes: recipe.nodes,
                edges: recipe.edges,
            },
            Default::default(),
            Default::default(),
            TriggerContext {
                issue_id: None,
                project_id: "p".into(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        );
        snapshot.provenance = Some(ExecutionProvenance {
            requested: RequestedExecution {
                preset: Some("report".into()),
                ..Default::default()
            },
            resolved: ResolvedExecution::Declarative {
                allocator_version: "execution-contract-v1".into(),
                features: None,
                score: None,
                tier: None,
                effort: None,
                skills_pinned: vec![pin],
                settings: Box::new(settings),
            },
        });
        snapshot
            .pinned_skill_packages
            .insert("guide".into(), package);
        let owner = snapshot.declarative_owner().unwrap().to_owned();
        let (requested, resolved) =
            cairn_db::execution_provenance::encode(snapshot.provenance.as_ref().unwrap()).unwrap();
        fx.db.execute(
            "INSERT INTO executions (id, recipe_id, project_id, status, started_at, snapshot, requested, resolved)
                VALUES ('e', 'report', 'p', 'running', 1, ?1, ?2, ?3)",
            params![snapshot.to_json().unwrap(), requested, resolved],
        )
        .await
        .unwrap();
        fx.db.execute(
            "INSERT INTO jobs (id, execution_id, recipe_node_id, project_id, node_name, status, uri_segment, created_at, updated_at)
                VALUES ('owner','e',?1,'p','Builder','pending','builder',1,1)",
            params![owner.as_str()],
        )
        .await
        .unwrap();

        std::fs::write(dir.join("SKILL.md"), body.replace("Original", "Changed")).unwrap();
        std::fs::write(dir.join("scripts/check.sh"), "printf changed").unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(fx._temp.path().join("restart-index")).unwrap());
        let restarted = Orchestrator::builder(
            Arc::new(DbState::new(fx.db.clone(), search)),
            Arc::new(TestServicesBuilder::new().build()),
            config.clone(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let launch_pins = job_prompt_pins(&restarted.db.local, "owner").await.unwrap();
        let sections = launch_pins.owner_sections.as_deref().unwrap();
        assert!(sections.contains("cairn:~/report"));
        assert!(sections.contains("independent reviewer"));
        assert!(!sections.contains("pull request"));
        let reviewer_node = snapshot
            .recipe
            .nodes
            .iter()
            .find(|node| {
                node.agent_config.as_ref().is_some_and(|config| {
                    config.constraints.same_band_as.as_deref() == Some(owner.as_str())
                })
            })
            .unwrap();
        fx.db
            .execute(
                "INSERT INTO jobs (id, execution_id, recipe_node_id, project_id, node_name, status, uri_segment, created_at, updated_at)
                 VALUES ('reviewer','e',?1,'p','Review','pending','review',1,1)",
                params![reviewer_node.id.as_str()],
            )
            .await
            .unwrap();
        let reviewer = job_prompt_pins(&restarted.db.local, "reviewer")
            .await
            .unwrap();
        assert!(reviewer.owner_sections.is_none());
        assert!(reviewer.skills.is_empty());

        let [(pin, package)] = launch_pins.skills.as_slice() else {
            panic!("Expected one frozen owner skill");
        };
        let prompt = crate::config::skills::pinned_skill_prompt(pin, package).unwrap();
        assert!(prompt.contains("Original"));
        assert!(!prompt.contains("Changed"));
        let (_, pinned) = pinned_skill_for_job(&fx.db, "owner", "guide")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pinned.files["scripts/check.sh"], b"printf original");
        assert_eq!(pinned.files["references/guide.md"], b"Original reference");

        for missing in [false, true] {
            if missing {
                snapshot.pinned_skill_packages.clear();
            } else {
                snapshot
                    .pinned_skill_packages
                    .get_mut("guide")
                    .unwrap()
                    .files
                    .insert("SKILL.md".into(), b"altered".to_vec());
            }
            fx.db
                .execute(
                    "UPDATE executions SET snapshot = ?1 WHERE id = 'e'",
                    params![snapshot.to_json().unwrap()],
                )
                .await
                .unwrap();
            let error = job_prompt_pins(&restarted.db.local, "owner")
                .await
                .err()
                .expect("Damaged pins must refuse launch");
            assert!(error.contains("guide"), "{error}");
            assert!(pinned_skill_for_job(&fx.db, "owner", "guide")
                .await
                .is_err());
        }
    }

    async fn seed_thread_session(fx: &Fixture, model: Option<&str>) {
        fx.db
            .execute(
                "INSERT INTO jobs (
                    id, thread_id, project_id, status, agent_config_id, current_session_id,
                    node_name, uri_segment, model, created_at, updated_at
                 ) VALUES ('j', 't', 'p', 'idle', 'thread', 's', 'thread', 'thread', ?1, 1, 1)",
                params![model],
            )
            .await
            .unwrap();
        fx.db
            .execute(
                "INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
                 VALUES('s','j','claude','open',1,1,1)",
                (),
            )
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_thread_session_with_no_model_selects_from_its_agents_allotment() {
        use super::super::config_loading::load_agent_config;
        use super::super::node_selection::{select_job_model, tests as selection};
        use cairn_config::allotment::model_ref;

        let fx = fixture("host-select-thread.db").await;
        seed_thread_session(&fx, None).await;
        selection::serve_claude_and_codex(&fx.orch, selection::codex_on_top());

        select_job_model(&fx.orch, &fx.db, &fx.job("j").await).unwrap();
        let stored = fx
            .orch
            .job_selection("j")
            .unwrap()
            .expect("a thread's first launch stores its selection");
        assert_eq!(model_ref(&stored.chosen), "codex/gpt-5.6-sol");
        assert_eq!(stored.extras.reasoning_effort, None, "{stored:?}");
        assert_eq!(fx.job("j").await.model.as_deref(), Some("gpt-5.6-sol"));
        assert_eq!(
            fx.db
                .query_opt_text("SELECT backend FROM sessions WHERE id = 's'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("codex"),
            "the unstarted session moves to the chosen provider"
        );

        fx.ensure("j", SnapshotFreshness::Tracking).await;
        let agent = load_agent_config(&fx.orch, &fx.job("j").await)
            .unwrap()
            .unwrap();
        assert_eq!(
            agent.selection.as_ref().map(model_ref).as_deref(),
            Some("codex/gpt-5.6-sol")
        );
        assert_eq!(agent.extras.as_ref(), Some(&stored.extras));

        selection::serve_claude_and_codex(&fx.orch, selection::two_makers());
        select_job_model(&fx.orch, &fx.db, &fx.job("j").await).unwrap();
        assert_eq!(fx.orch.job_selection("j").unwrap().as_ref(), Some(&stored));

        let mut stale_job = fx.job("j").await;
        let custom = crate::models::ModelSelection::new("custom", Model::new("gpt-5.6-sol"));
        seat_job_selection(&fx.orch, "j", &custom).await.unwrap();
        let agent =
            super::super::config_loading::load_launch_agent_config(&fx.orch, &mut stale_job)
                .unwrap()
                .unwrap();
        assert_eq!(agent.selection.as_ref(), Some(&custom));

        let neon = crate::models::ModelSelection::new("agy", Model::new("gemini-4-neon-high"));
        seat_job_selection(&fx.orch, "j", &neon).await.unwrap();
        let agent =
            super::super::config_loading::load_launch_agent_config(&fx.orch, &mut stale_job)
                .unwrap()
                .unwrap();
        assert_eq!(stale_job.model.as_deref(), Some("gemini-4-neon-high"));
        assert_eq!(
            crate::backends::effective_backend_name(
                agent.selection.as_ref(),
                stale_job.model.as_deref()
            )
            .as_deref(),
            Some("agy"),
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_thread_that_already_ran_is_not_reselected() {
        use super::super::node_selection::{select_job_model, tests as selection};

        let fx = fixture("host-select-started.db").await;
        seed_thread_session(&fx, None).await;
        fx.db
            .execute(
                "UPDATE sessions SET backend_id = 'cli-1' WHERE id = 's'",
                (),
            )
            .await
            .unwrap();
        selection::serve_claude_and_codex(&fx.orch, selection::two_makers());

        select_job_model(&fx.orch, &fx.db, &fx.job("j").await).unwrap();
        assert_eq!(fx.orch.job_selection("j").unwrap(), None);
        assert_eq!(fx.job("j").await.model, None);
    }

    #[tokio::test]
    async fn thread_run_resolves_its_fence_through_the_ordinary_walk() {
        let fx = fixture("host-snapshot-fence-walk.db").await;
        seed_thread_session(&fx, None).await;
        fx.db
            .execute(
                "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at, start_mode)
                 VALUES ('r', 'p', 'j', 'live', 1, 1, 'resume')",
                (),
            )
            .await
            .unwrap();

        assert_eq!(
            crate::authorization::fence::resolve_fence_policy(&fx.orch, Some("r")).await,
            None,
            "before the ensure there is no snapshot to resolve through"
        );

        fx.ensure("j", SnapshotFreshness::Tracking).await;

        assert_eq!(
            crate::authorization::fence::resolve_fence_policy(&fx.orch, Some("r")).await,
            Some(Fence::Allow)
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn held_and_in_progress_legacy_steps_load_their_frozen_instructions() {
        use super::super::config_loading::load_launch_agent_config;

        let fx = fixture("retired-agent-frozen-launch.db").await;
        seed_thread_session(&fx, None).await;
        for (status, id, prompt, read_only) in [
            ("held", "Build", "Finish the held implementation.", false),
            (
                "running",
                "PR-Review",
                "Review the completed implementation.",
                true,
            ),
        ] {
            let snapshot = serde_json::json!({
                "recipe": {
                    "id": "build", "name": "Build", "description": null,
                    "trigger": "manual", "nodes": [], "edges": []
                },
                "agents": {
                    (id): { "id": id, "name": id, "description": "", "prompt": prompt,
                            "readOnly": read_only, "tools": [] }
                },
                "skills": {},
                "triggerContext": { "projectId": "p", "triggerType": "manual" },
                "createdAt": 1
            })
            .to_string();
            fx.db.execute(
                "INSERT INTO executions (id, recipe_id, project_id, status, started_at, snapshot, triggered_by)
                 VALUES (?1, 'build', 'p', ?1, 1, ?2, 'manual')",
                params![status, snapshot],
            ).await.unwrap();
            fx.db.execute(
                "UPDATE jobs SET thread_id = NULL, execution_id = ?1, agent_config_id = ?2 WHERE id = 'j'",
                params![status, id],
            ).await.unwrap();
            let mut job = fx.job("j").await;
            let agent = load_launch_agent_config(&fx.orch, &mut job)
                .unwrap()
                .unwrap();
            assert_eq!(agent.id, id);
            assert_eq!(agent.prompt, prompt);
            assert_eq!(agent.read_only, read_only);
        }
        fx.db
            .execute(
                "UPDATE jobs SET agent_config_id = 'Planner' WHERE id = 'j'",
                (),
            )
            .await
            .unwrap();
        let error = load_launch_agent_config(&fx.orch, &mut fx.job("j").await)
            .expect_err("an unsnapshotted retired agent must not start");
        assert!(error.contains("no saved instructions"), "{error}");
    }

    #[tokio::test]
    async fn backfill_repairs_a_delegation_only_snapshot_and_keeps_its_packets() {
        let fx = fixture("host-snapshot-backfill-delegation.db").await;
        seed_thread_session(&fx, Some("opus")).await;

        let delegated = serde_json::json!({
            "id": "pkt-1",
            "parentJobId": "j",
            "origin": "task_tool",
            "title": "Review",
            "problemStatement": "Review the change",
            "agentConfigId": "pr-review",
            "ownership": { "cwd": "/tmp/p" },
            "outputContract": { "schemaType": "return" },
            "status": "pending",
            "createdAt": 1
        });
        let snapshot = serde_json::json!({
            "recipe": {
                "id": "host-j", "name": "Session Host", "description": null,
                "trigger": "manual", "nodes": [], "edges": []
            },
            "agents": {
                "pr-review": {
                    "id": "pr-review", "name": "PR Review", "description": "",
                    "prompt": "review", "tools": [], "disallowedTools": null, "skills": null
                }
            },
            "skills": {},
            "triggerContext": { "issueId": null, "projectId": "p", "triggerType": "manual" },
            "delegatedPackets": [delegated],
            "createdAt": 1
        })
        .to_string();
        fx.db
            .execute(
                "INSERT INTO executions (id, recipe_id, project_id, status, started_at, snapshot, triggered_by)
                 VALUES ('e', 'host-j', 'p', 'running', 1, ?1, 'manual')",
                params![snapshot.as_str()],
            )
            .await
            .unwrap();
        fx.db
            .execute("UPDATE jobs SET execution_id = 'e' WHERE id = 'j'", ())
            .await
            .unwrap();

        let stale_job = fx.job("j").await;
        let selection = crate::models::ModelSelection::new("agy", Model::new("gemini-4-neon-high"));
        let execution_id = seat_job_selection(&fx.orch, "j", &selection).await.unwrap();
        fx.write_agent(
            "thread",
            &thread_agent("Revised while tracking.")
                .replace("models: [lg]", "models: [claude/gemini-4-neon-high]"),
        );
        ensure_host_agent_snapshot(&fx.orch, &stale_job, SnapshotFreshness::Tracking)
            .await
            .unwrap();

        assert_eq!(
            execution_id, "e",
            "the repair is in place, not a second host"
        );
        let repaired = fx.snapshot("e").await;
        assert_eq!(
            repaired.agents["thread"].selection.as_ref(),
            Some(&selection)
        );
        assert!(repaired.agents["thread"].edited_keys.is_empty());
        assert!(repaired.agents["thread"]
            .prompt
            .contains("Revised while tracking."));
        assert_eq!(
            fx.job("j").await.model.as_deref(),
            Some("gemini-4-neon-high")
        );
        assert!(
            repaired.agents.contains_key("pr-review"),
            "the delegated agent must survive the repair"
        );
        assert_eq!(
            repaired.inline_delegated_packets.len(),
            1,
            "the packets booked in this snapshot must survive the repair"
        );
    }

    #[tokio::test]
    async fn edited_model_and_account_keep_tracking_the_prompt() {
        use super::super::node_selection::tests as selection;
        let fx = fixture("host-snapshot-tracking-refresh.db").await;
        seed_thread_session(&fx, None).await;
        selection::serve_claude_and_codex(&fx.orch, selection::codex_on_top());
        let execution_id = fx.ensure("j", SnapshotFreshness::Tracking).await;
        let pin = crate::models::ModelSelection::new("claude", Model::new("sonnet"));
        let account = serde_json::json!({"account": "chosen-account"});
        crate::execution::snapshot_edit::update_execution_agent(
            &fx.orch,
            &execution_id,
            "thread",
            serde_json::json!({ "selection": pin, "providerAccount": account }),
            None,
            None,
        )
        .await
        .unwrap();
        fx.write_agent("thread", &thread_agent("Hold the topic, revised."));
        fx.ensure("j", SnapshotFreshness::Tracking).await;
        let snapshot = fx.snapshot(&execution_id).await;
        let agent = &snapshot.agents["thread"];
        assert!(agent.prompt.contains("revised"));
        assert_eq!(agent.selection.as_ref(), Some(&pin));
        assert_eq!(
            serde_json::to_value(&agent.provider_account).unwrap(),
            account
        );
        assert_eq!(
            agent.edited_keys,
            std::collections::BTreeSet::from([
                "selection".to_string(),
                "providerAccount".to_string(),
            ])
        );
    }

    #[tokio::test]
    async fn legacy_customization_metadata_does_not_freeze_the_prompt() {
        for (stamped, audited, name) in [
            (true, false, "legacy-unaudited.db"),
            (true, true, "legacy-audited.db"),
            (false, false, "legacy-unstamped.db"),
        ] {
            let fx = fixture(name).await;
            seed_thread_session(&fx, Some("sonnet")).await;
            let execution_id = fx.ensure("j", SnapshotFreshness::Tracking).await;
            let mut raw = serde_json::to_value(fx.snapshot(&execution_id).await).unwrap();
            let agent = raw["agents"]["thread"].as_object_mut().unwrap();
            agent.remove("editedKeys");
            agent.remove("editedAt");
            if stamped {
                agent.insert("editedAt".into(), 1.into());
            }
            agent.insert(
                "extras".into(),
                serde_json::json!({"reasoningEffort": "high"}),
            );
            agent.insert(
                "providerAccount".into(),
                serde_json::json!({"account": "chosen-account"}),
            );
            let json = raw.to_string();
            fx.db
                .execute(
                    "UPDATE executions SET snapshot = ?1 WHERE id = ?2",
                    params![json.as_str(), execution_id.as_str()],
                )
                .await
                .unwrap();
            if audited {
                fx.db.execute(
                    "INSERT INTO execution_agent_edits (id, execution_id, agent_id, created_at, changed, before, after) VALUES ('edit', ?1, 'thread', 1, ?2, '{}', '{}')",
                    params![execution_id.as_str(), r#"["selection","providerAccount"]"#],
                ).await.unwrap();
            }
            fx.write_agent("thread", &thread_agent("Current definition prompt."));
            fx.ensure("j", SnapshotFreshness::Tracking).await;
            let snapshot = fx.snapshot(&execution_id).await;
            let agent = &snapshot.agents["thread"];
            assert!(agent.prompt.contains("Current definition prompt."));
            assert_eq!(agent.selection.as_ref().unwrap().model.as_str(), "sonnet");
            assert_eq!(
                serde_json::to_value(&agent.provider_account).unwrap(),
                serde_json::json!({"account": "chosen-account"})
            );
            assert!(!agent.edited_keys.contains("prompt"));
            assert!(agent.edited_keys.contains("extras"));
            assert_eq!(
                agent.extras.as_ref().unwrap().reasoning_effort.as_deref(),
                Some("high")
            );
        }
    }

    #[tokio::test]
    async fn an_edited_prompt_stays_while_other_fields_follow_the_definition() {
        let fx = fixture("host-snapshot-edit-freezes.db").await;
        seed_thread_session(&fx, None).await;
        let execution_id = fx.ensure("j", SnapshotFreshness::Tracking).await;

        let mut edited = fx.snapshot(&execution_id).await.agents["thread"].clone();
        edited.prompt = "Customized for this thread.".to_string();
        crate::execution::snapshot_edit::update_execution_agent(
            &fx.orch,
            &execution_id,
            "thread",
            serde_json::json!({ "prompt": edited.prompt }),
            None,
            None,
        )
        .await
        .unwrap();

        fx.write_agent(
            "thread",
            &thread_agent("Hold the topic, revised.").replace("fence: allow", "fence: ask"),
        );
        fx.ensure("j", SnapshotFreshness::Tracking).await;

        assert_eq!(
            fx.snapshot(&execution_id).await.agents["thread"].fence,
            Some(Fence::Ask)
        );
        assert_eq!(
            fx.snapshot(&execution_id).await.agents["thread"].prompt,
            "Customized for this thread.",
            "an explicit edit must not be reverted by a file change"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn delegated_recovery_keeps_the_selected_provider() {
        use super::super::lifecycle::continue_job_launch_locked_for_recovery;
        use crate::execution::model_selection::{Requirement, RequirementSource, SelectionRecord};
        use crate::models::ModelSelection;
        use cairn_config::allotment::AllotmentEntry;

        let fx = fixture("delegated-recovery-provider.db").await;
        seed_thread_session(&fx, None).await;
        let default = ModelSelection::new("claude", Model::new("sonnet"));
        let execution_id = seat_job_selection(&fx.orch, "j", &default).await.unwrap();
        fx.db
            .execute(
                "INSERT INTO jobs (
                    id, parent_job_id, execution_id, thread_id, project_id, status,
                    agent_config_id, current_session_id, node_name, uri_segment, model,
                    created_at, updated_at
                 ) VALUES ('child', 'j', ?1, 't', 'p', 'idle', 'thread', 'agy-session',
                           'child', 'child', 'gemini-4-neon', 1, 1)",
                params![execution_id],
            )
            .await
            .unwrap();
        fx.db
            .execute(
                "INSERT INTO sessions (
                    id, job_id, backend, status, terminal_reason, sequence,
                    created_at, updated_at, closed_at
                 ) VALUES ('agy-session', 'child', 'agy', 'closed', ?1, 1, 1, 1, 1)",
                params![crate::orchestrator::lifecycle::ALREADY_TERMINAL_RECONCILED_REASON],
            )
            .await
            .unwrap();

        let chosen = ModelSelection::new("agy", Model::new("gemini-4-neon"));
        fx.orch
            .store_job_selection(
                "child",
                &SelectionRecord {
                    allotment: vec![AllotmentEntry::Model(chosen.clone())],
                    requirement: Requirement {
                        effort: None,
                        source: RequirementSource::AllotmentTop,
                        note: "delegated override".into(),
                    },
                    band: None,
                    candidates: vec![],
                    chosen,
                    maker: None,
                    account: None,
                    extras: Default::default(),
                    relaxations: vec![],
                    provenance: "delegated override".into(),
                    subject: Default::default(),
                },
            )
            .unwrap();

        let lock = fx.orch.job_launch_lock("child");
        let launch =
            continue_job_launch_locked_for_recovery(&fx.orch, "child", None, lock.lock().unwrap());
        assert_eq!(
            fx.db
                .query_opt_text(
                    "SELECT s.backend FROM jobs j JOIN sessions s ON s.id = j.current_session_id
                     WHERE j.id = 'child' AND s.sequence = 2 AND s.parent_session_id = 'agy-session'",
                    (),
                )
                .await
                .unwrap()
                .as_deref(),
            Some("agy"),
            "recovery must persist an Agy successor: {launch:?}"
        );
    }

    #[tokio::test]
    async fn an_execution_owned_snapshot_stays_frozen() {
        let fx = fixture("host-snapshot-frozen-execution.db").await;
        seed_thread_session(&fx, None).await;
        let execution_id = fx.ensure("j", SnapshotFreshness::Tracking).await;

        fx.write_agent("thread", &thread_agent("Hold the topic, revised."));
        fx.ensure("j", SnapshotFreshness::Frozen).await;

        assert!(
            !fx.snapshot(&execution_id).await.agents["thread"]
                .prompt
                .contains("revised"),
            "a frozen host must not pick up a file change"
        );
    }

    #[tokio::test]
    async fn an_agentless_job_still_gets_a_host_execution() {
        let fx = fixture("host-snapshot-agentless.db").await;
        fx.db
            .execute(
                "INSERT INTO jobs (id, project_id, status, node_name, uri_segment, created_at, updated_at)
                 VALUES ('j', 'p', 'running', 'flow', 'flow', 1, 1)",
                (),
            )
            .await
            .unwrap();

        let execution_id = fx.ensure("j", SnapshotFreshness::Frozen).await;

        assert_eq!(
            fx.job_execution_id("j").await.as_deref(),
            Some(execution_id.as_str())
        );
        assert!(fx.snapshot(&execution_id).await.agents.is_empty());
    }

    #[tokio::test]
    async fn an_unresolvable_agent_refuses_to_establish_the_invariant() {
        let fx = fixture("host-snapshot-unresolvable-agent.db").await;
        seed_thread_session(&fx, None).await;
        std::fs::remove_file(fx.agents_dir.join("thread.md")).unwrap();

        let job = fx.job("j").await;
        ensure_host_agent_snapshot(&fx.orch, &job, SnapshotFreshness::Tracking)
            .await
            .expect_err("an agent that cannot be resolved has no snapshot to stand in for it");

        assert_eq!(fx.job_execution_id("j").await, None);
    }

    #[tokio::test]
    async fn an_unresolvable_agent_keeps_a_snapshot_that_already_exists() {
        let fx = fixture("host-snapshot-unresolvable-refresh.db").await;
        seed_thread_session(&fx, None).await;
        let execution_id = fx.ensure("j", SnapshotFreshness::Tracking).await;
        std::fs::remove_file(fx.agents_dir.join("thread.md")).unwrap();

        assert_eq!(
            fx.ensure("j", SnapshotFreshness::Tracking).await,
            execution_id
        );
        assert!(!fx.snapshot(&execution_id).await.agents["thread"]
            .prompt
            .is_empty());
    }

    #[tokio::test]
    async fn a_thread_is_configurable_before_its_first_turn() {
        let fx = fixture("host-snapshot-before-first-turn.db").await;
        seed_thread_session(&fx, None).await;
        assert_eq!(
            fx.job_execution_id("j").await,
            None,
            "a session job takes no execution until it launches or is edited"
        );

        let execution_id = ensure_job_agent_snapshot(&fx.orch, "j")
            .await
            .unwrap()
            .expect("host execution");

        assert_eq!(
            fx.job_execution_id("j").await.as_deref(),
            Some(execution_id.as_str())
        );
        assert!(fx
            .snapshot(&execution_id)
            .await
            .agents
            .contains_key("thread"));
    }
}

#[cfg(test)]
mod resolution_tests {
    #[test]
    fn completed_ask_event_metadata_keeps_canonical_receipt_provenance() {
        let receipt = cairn_db::models::ResolutionReceipt {
            id: Some("receipt-1".into()),
            surface: "channel_reply".into(),
            provider: Some("discord".into()),
            conversation: Some("discord:guild/channel".into()),
            actor: Some("discord:guild/channel:user-7".into()),
            resolved_at: 1_786_590_123,
        };
        let metadata = serde_json::json!({ "resolution": receipt });
        assert_eq!(metadata["resolution"]["provider"], "discord");
        assert_eq!(
            metadata["resolution"]["conversation"],
            "discord:guild/channel"
        );
        assert_eq!(
            metadata["resolution"]["actor"],
            "discord:guild/channel:user-7"
        );
        assert_eq!(metadata["resolution"]["resolvedAt"], 1_786_590_123_i64);
    }
}
