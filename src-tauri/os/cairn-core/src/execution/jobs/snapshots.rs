use super::*;
use cairn_config::library::LibraryRoots;
use cairn_session::agent_process::stream::TranscriptJson;

use cairn_config::skills::{execution_skill_revision, matching_pinned_skill_index};
use std::collections::BTreeMap;

pub type VerifiedSkillPin = (
    cairn_domain::ExecutionSkillPin,
    cairn_domain::PinnedSkillPackage,
);

#[doc(hidden)]
pub fn verify_job_skill_pins<'a>(
    pins: impl Iterator<Item = &'a cairn_domain::ExecutionSkillPin>,
    packages: &BTreeMap<String, cairn_domain::PinnedSkillPackage>,
) -> Result<Vec<VerifiedSkillPin>, cairn_core_base::storage::DbError> {
    use cairn_core_base::storage::DbError;
    pins.map(|pin| {
        let package = packages
            .get(&pin.name)
            .ok_or_else(|| DbError::Row(format!("Missing pinned skill '{}'", pin.name)))?;
        if execution_skill_revision(package).map_err(DbError::Row)? != pin.revision {
            return Err(DbError::Row(format!(
                "Corrupt content for pinned skill '{}'",
                pin.name
            )));
        }
        Ok((pin.clone(), package.clone()))
    })
    .collect()
}

pub async fn pinned_skill_for_job(
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
    skill_name: &str,
) -> Result<Option<VerifiedSkillPin>, String> {
    let mut skills = job_prompt_pins(db, job_id).await?.skills;
    let index =
        matching_pinned_skill_index(skills.iter().map(|(pin, _)| pin.name.as_str()), skill_name);
    Ok(index.map(|index| skills.remove(index)))
}

#[derive(Default)]
#[doc(hidden)]
pub struct JobPromptPins {
    pub skills: Vec<VerifiedSkillPin>,
    pub owner_sections: Option<String>,
    pub neutral_owner_body: Option<String>,
}

#[doc(hidden)]
pub async fn job_prompt_pins(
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
        cairn_core_base::library_roots::load(&db, &orch.config_dir, Some(&project_id)).await?;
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
                    network: agent.network,
                    allowed_mcp_servers: agent.allowed_mcp_servers.clone(),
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
    let execution_id = seat_host_agent_snapshot(orch, job, freshness).await?;
    if let (Some(thread_id), None) = (&job.thread_id, &job.parent_job_id) {
        cairn_fleet::project_services::network::hold_to_thread_network(orch, thread_id).await;
    }
    Ok(execution_id)
}

async fn seat_host_agent_snapshot(
    orch: &Orchestrator,
    job: &DbJob,
    freshness: SnapshotFreshness,
) -> Result<Option<String>, String> {
    let recorded = orch
        .load_job_selection(&job.id)
        .await?
        .map(|record| record.chosen);
    let Some(execution_id) = job.execution_id.clone() else {
        return create_host_execution(orch, job, job.agent_config_id.as_deref(), recorded.as_ref())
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
        recorded.as_ref(),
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
    recorded: Option<&crate::models::ModelSelection>,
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

    // WHY: Reload both fields under the lock rather than replacing a newer pin with pre-lock state.
    let current = if freshness == SnapshotFreshness::Tracking {
        use cairn_core_base::storage::RowExt;
        db.query_opt(
            "SELECT model, selection FROM jobs WHERE execution_id = ?1 AND agent_config_id = ?2 AND thread_id IS NOT NULL AND parent_job_id IS NULL LIMIT 1",
            (execution_id.to_string(), agent_config_id.to_string()),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
        )
        .await
        .map_err(|error| db_error("Failed to read tracking host model", error))?
    } else {
        None
    };
    let current_record = current
        .as_ref()
        .and_then(|(_, selection)| selection.as_deref())
        .map(serde_json::from_str::<crate::execution::model_selection::SelectionRecord>)
        .transpose()
        .map_err(|error| format!("a stored selection does not parse: {error}"))?;
    let (job_model, recorded) = match &current {
        Some((model, _)) => (
            model.as_deref(),
            current_record.as_ref().map(|record| &record.chosen),
        ),
        None => (job_model, recorded),
    };
    let carried = stored
        .as_ref()
        .and_then(|agent| agent.selection.as_ref())
        .filter(|selection| Some(selection.model.as_str()) == job_model)
        .or(recorded);

    // WHY: An existing snapshot can survive a temporary config read failure; a missing snapshot cannot supply launch policy.
    let resolution = orch
        .library_roots_async(Some(project_id))
        .await
        .and_then(|roots| {
            let agent = resolve_host_agent(&roots, agent_config_id, job_model, carried)?;
            Ok((roots, agent))
        });
    let (roots, mut resolved) = match resolution {
        Ok(resolved) => resolved,
        // WHY: an agent named by its workspace copy was named so nothing else could answer for it,
        // so work stops when that copy is gone instead of continuing on what it last said.
        Err(error)
            if matches!(
                cairn_config::library::LibraryRef::parse(
                    cairn_config::library::LibraryKind::Agent,
                    agent_config_id,
                ),
                Ok(cairn_config::library::LibraryRef::Workspace(_))
            ) =>
        {
            return Err(error)
        }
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

#[doc(hidden)]
pub async fn seat_job_selection(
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
        Some(selection),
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
    if agent.selection.as_ref() == Some(selection) {
        use cairn_core_base::storage::RowExt;
        let mut rows = conn
            .query("SELECT model, selection FROM jobs WHERE id = ?1", (job_id,))
            .await?;
        if let Some(row) = rows.next().await? {
            let model = row.opt_text(0)?;
            let recorded = row.opt_text(1)?;
            if model.as_deref() == Some(selection.model.as_str())
                && recorded.as_deref().is_none_or(|json| {
                    serde_json::from_str::<crate::execution::model_selection::SelectionRecord>(json)
                        .is_ok_and(|record| record.chosen == *selection)
                })
            {
                return Ok(());
            }
        }
    }
    agent.selection = Some(selection.clone());
    let json = snapshot
        .to_json()
        .map_err(cairn_core_base::storage::DbError::Row)?;
    conn.execute(
        "UPDATE executions SET snapshot = ?1 WHERE id = ?2",
        (json, execution_id),
    )
    .await?;
    cairn_db::db_records::edit_job_model_conn(
        conn,
        job_id,
        selection.model.as_str(),
        chrono::Utc::now().timestamp(),
    )
    .await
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
#[doc(hidden)]
pub fn host_skill_snapshots(
    roots: &LibraryRoots,
    agent: &AgentSnapshot,
) -> HashMap<String, crate::models::SkillSnapshot> {
    let mut out = HashMap::new();
    let Some(skill_ids) = agent.skills.as_ref().filter(|ids| !ids.is_empty()) else {
        return out;
    };
    let Ok(file_skills) = cairn_config::skills::list_skills(roots) else {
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

const HANDOFF_WITHDRAWN: &str = "the handoff this seed was built from was withdrawn";

pub(super) enum Carries<'a> {
    Nothing,
    Pushes(&'a [crate::orchestrator::attention_push::PushReceipt]),
    ThreadMessage(&'a str),
    Handoff(&'a str),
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
        Carries::Handoff(rollover_id) => {
            if !crate::transcripts::stream_store::insert_seed_applying_handoff(
                owning,
                event,
                rollover_id.to_string(),
            )? {
                return Err(HANDOFF_WITHDRAWN.to_string());
            }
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
    handoff: Option<&str>,
    now: i32,
    turn_id: Option<&str>,
) -> Result<bool, String> {
    let stored = store_user_like_event_with_turn(
        orch,
        run_id,
        session_id,
        content,
        now,
        turn_id,
        "user:seed",
        handoff.map_or(Carries::Nothing, Carries::Handoff),
    );
    match stored {
        Err(error) if error == HANDOFF_WITHDRAWN => Ok(false),
        stored => stored.map(|()| true),
    }
}

pub fn store_launch_event_with_turn(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    content: &str,
    now: i32,
    turn_id: Option<&str>,
    initial_input_is_operator: bool,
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
        raw: Some(serde_json::json!({
            crate::transcripts::RELAYED_INPUT_KEY: !initial_input_is_operator,
        })),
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
        false,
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
    blocking: cairn_core_base::resource_support::blocking::BlockingResult,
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

#[doc(hidden)]
pub struct AttentionDelivery<'a> {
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
        raw: Some(
            serde_json::json!({ "attention_delivery_origin": "opening", "delivery_items": delivery_items,
            "attention_push_ids": pushes.iter().map(|push| &push.id).collect::<Vec<_>>() }),
        ),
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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub fn store_user_event_with_turn(
        orch: &Orchestrator,
        run_id: &str,
        session_id: &str,
        content: &str,
        now: i32,
        turn_id: Option<&str>,
    ) -> Result<(), String> {
        super::store_user_event_with_turn(orch, run_id, session_id, content, now, turn_id)
    }

    pub fn store_seed_event_with_turn(
        orch: &Orchestrator,
        run_id: &str,
        session_id: &str,
        content: &str,
        handoff: Option<&str>,
        now: i32,
        turn_id: Option<&str>,
    ) -> Result<bool, String> {
        super::store_seed_event_with_turn(orch, run_id, session_id, content, handoff, now, turn_id)
    }

    pub fn store_attention_push_event(
        orch: &Orchestrator,
        run_id: &str,
        session_id: &str,
        delivery: AttentionDelivery<'_>,
        pushes: &[crate::orchestrator::attention_push::PushReceipt],
        now: i32,
        turn_id: Option<&str>,
    ) -> Result<String, String> {
        super::store_attention_push_event(orch, run_id, session_id, delivery, pushes, now, turn_id)
    }
}
