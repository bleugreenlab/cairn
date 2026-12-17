use super::*;
use cairn_config::library::LibraryRoots;
use cairn_session::agent_process::stream::TranscriptJson;

pub(super) struct AgentSnapshotData {
    pub(super) agent: Option<AgentConfig>,
}

/// Store a queued message with its actual authorship and durable identity.
pub(crate) fn store_queued_event_with_turn(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    message: &crate::messages::queued::QueuedMessage,
    now: i32,
    turn_id: Option<&str>,
) -> Result<String, String> {
    store_transcript_event_with_turn(
        orch,
        run_id,
        session_id,
        now,
        turn_id,
        queued_transcript_event(session_id, message),
        Carries::Nothing,
    )
}

/// Exercise the resume path's durable claim and event write without a provider.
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
    if !message.is_operator_message() {
        event.event_type = "system:message".to_string();
        event.content = Some(message.render());
        event.raw = Some(serde_json::json!({
            "queued_message_id": message.id,
            "kind": message.kind,
            "resolution": message.resolution,
        }));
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
            // Carry the snapshot's concrete atomic selection + extras straight
            // through to the runtime AgentConfig — no re-resolution.
            let agent = snapshot
                .agents
                .get(&agent_config_id)
                .map(|agent: &AgentSnapshot| AgentConfig {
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

/// Whether a host execution's agent snapshot still tracks the agent definition
/// it was resolved from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SnapshotFreshness {
    /// Re-resolve from the agent files, retaining explicitly edited fields.
    /// A thread session lives for months, so definition changes must continue
    /// reaching it even after an operator pins its model or account.
    Tracking,
    /// Never re-resolve. An execution's snapshot IS its reproducibility
    /// guarantee: what ran is what was captured when it started.
    Frozen,
}

impl SnapshotFreshness {
    /// Derive freshness from job ownership. A thread's session job is the only
    /// long-lived host; every other job belongs to an execution and stays
    /// frozen.
    pub(crate) fn for_job(job: &DbJob) -> Self {
        match crate::threads::owner_of_job(job) {
            crate::threads::JobOwner::Thread => SnapshotFreshness::Tracking,
            crate::threads::JobOwner::Issue | crate::threads::JobOwner::Unknown => {
                SnapshotFreshness::Frozen
            }
        }
    }
}

/// Guarantee that this job's host execution exists and that its snapshot carries
/// the job's OWN agent, then return the execution id.
///
/// The walk that resolves a run's fence (`resolve_fence_policy`) and the OS
/// sandbox policy beside it both go run → job → execution → snapshot →
/// `agents[agent_config_id]`. That walk can only answer for an agent some
/// snapshot names. A thread session job is created with `execution_id` NULL, and
/// its first delegation stamps on a synthetic execution whose `agents` map holds
/// only the DELEGATED agents — so a thread's own agent appeared in no snapshot
/// anywhere and the walk resolved to nothing. Rather than teach the walk about
/// threads, this puts the snapshot where the walk already looks, which is why
/// `permission.rs`, `runs/batches/sandbox_policy.rs`, and `config_loading.rs` need no
/// thread-specific branch.
///
/// Four cases, in order: no execution at all (create one); an execution whose
/// snapshot lacks this agent (repair it IN PLACE, so a thread that has already
/// delegated keeps its `delegated_packets`); a tracking host (re-resolve with
/// edited fields retained); a frozen host (leave alone). Idempotent.
pub(crate) async fn ensure_host_agent_snapshot(
    orch: &Orchestrator,
    job: &DbJob,
    freshness: SnapshotFreshness,
) -> Result<Option<String>, String> {
    let Some(execution_id) = job.execution_id.clone() else {
        return create_host_execution(orch, job, job.agent_config_id.as_deref(), None)
            .await
            .map(Some);
    };
    // A job with no agent of its own (a workflow run, say) still wants a host to
    // book its packets in; there is simply nothing to snapshot for it.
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

/// The half of [`ensure_host_agent_snapshot`] that needs no job row: guarantee
/// that an existing execution's snapshot carries `agent_config_id`, resolved
/// with `job_model` composed in, from `project_id`'s selected config source.
/// A caller about to create a job on that
/// execution establishes its agent here first, so a job whose fence could never
/// resolve is refused before any row of it exists.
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
    // Serialize the read-modify-write against `persist_task_packet`, which books
    // delegated packets into this same snapshot.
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

    // A launch may have loaded its job before a model edit acquired this lock.
    // Never refresh away the newer pin using that stale model.
    let current_model = if freshness == SnapshotFreshness::Tracking {
        db.query_opt_text(
            "SELECT model FROM jobs WHERE execution_id = ?1 AND agent_config_id = ?2 AND thread_id IS NOT NULL AND parent_job_id IS NULL LIMIT 1",
            (execution_id.to_string(), agent_config_id.to_string()),
        ).await.map_err(|error| db_error("Failed to read tracking host model", error))?
    } else {
        None
    };
    let job_model = current_model.as_deref().or(job_model);

    // Establishing the invariant is loud; keeping it CURRENT is not. A stored
    // snapshot is already a complete answer for the fence walk, so an agent
    // definition that momentarily will not resolve — renamed, mid-edit, a config
    // root not mounted — must not brick the turn. It just stops tracking until
    // the definition resolves again. A snapshot that does not exist yet has no
    // such fallback, and that case propagates below.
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

/// [`ensure_host_agent_snapshot`] addressed by job id, for a caller that holds
/// no loaded job — the agent-snapshot editor, which needs a snapshot to edit
/// before the job's first turn has created one.
///
/// A thread's session job is created with `execution_id` NULL and acquires its
/// host on its first launch. Without this, configuring a thread would only be
/// possible after it had already taken a turn on the defaults, which is the one
/// moment configuring it is least useful. The operation is the launch funnel's
/// own, and it is idempotent, so opening the editor early simply establishes
/// what the first turn would have.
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

/// Seat a thread session job's explicit selection in its host, creating the
/// host if needed. Existing agent customizations and tracking status survive.
/// The job model and existing host pin are written in one transaction.
///
/// `jobs.model` stores only the name, and every launch re-resolves a tracking
/// host from the agent files and that name; the pin seated here is the
/// selection that re-resolution keeps the provider from
/// ([`resolve_host_agent`]). Seating the pin does not customize other fields.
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
    // Older delegation hosts may not yet carry their own thread agent.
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

/// Seat the pair inside a caller's transaction while it holds the execution
/// lock. Snapshot edits use this same writer so the pin cannot be replayed
/// over a newer edit after the lock is released.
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

/// A new thread's host execution with its explicit selection pinned, built
/// before the thread's birth transaction so the birth can install it with the
/// session ([`install_prepared_host_conn`]). A thread whose model's provider its
/// name does not imply then never exists without its pin, not even for an
/// instant a first turn could resolve the wrong provider in.
#[derive(Debug, Clone)]
pub(crate) struct PreparedHost {
    snapshot: ExecutionSnapshot,
    agent_id: String,
    selection: crate::models::ModelSelection,
}

/// Read the agent files and shared skill prompts a host needs: the part of
/// [`create_host_execution`] that cannot run inside a database transaction.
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
        continuity: Default::default(),
        recipe: crate::models::RecipeSnapshot {
            // Named for its job at install, once the birth has minted it.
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

/// Install a prepared host for a thread session job created in the same
/// transaction, and seat its selection through the one pin writer
/// ([`seat_job_selection_conn`]).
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

/// Create the passive host execution for a job that owns no recipe, seeded with
/// the job's own agent, and point the job at it.
///
/// The shape is the synthetic delegation host's: `seq` and `issue_id` only for
/// an issue-owned job, `project_id` only otherwise, and a deliberately EMPTY
/// recipe — DAG advancement then sees nothing to run, so a host execution never
/// schedules anything of its own.
async fn create_host_execution(
    orch: &Orchestrator,
    job: &DbJob,
    agent_config_id: Option<&str>,
    carried: Option<&crate::models::ModelSelection>,
) -> Result<String, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &job.id)
        .await
        .map_err(|e| e.to_string())?;
    // The caller's job row may be a moment stale; a host created since is the
    // one to use, never a second one.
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

/// Load a host job's agent from configuration files ([`FileAgent::snapshot`]).
///
/// Loud on failure: a snapshot with an empty prompt reads as a placeholder
/// downstream, so an unloadable agent must propagate rather than be written.
///
/// `jobs.model` is the authoritative launch fact — `effective_backend_name`
/// deliberately prefers it over the config's selection (CAIRN-3798) — so when it
/// is set the snapshot's `selection` is DERIVED from it. That is what makes the
/// two agree instead of compete, and it is what a per-thread agent editor
/// displays. Because a tracking host snapshot re-reads its agent every launch, a
/// model change on the job flows into the snapshot on the next turn with no
/// second write path.
///
/// The model's provider comes from a selection naming that same model:
/// `carried`, the explicit pin the host already holds, else the agent
/// definition's own selection. Only with neither is it
/// inferred from the name, which cannot name a provider such as Antigravity's;
/// a re-resolution that dropped the carried pin would move the thread onto
/// the inferred provider on its next turn.
///
/// [`FileAgent::snapshot`]: crate::config::agents::FileAgent::snapshot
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

/// Skill snapshots for a host execution: only the skills the agent explicitly
/// names.
///
/// The runtime reads `AgentSnapshot.skills`; this map exists for display parity
/// with recipe executions. A tracking host rewrites its snapshot whenever the
/// agent definition moves, and copying every skill's full prompt in each time
/// would be a large write for a field nothing at runtime reads. An agent that
/// names none inherits all of them, which is not an enumerable reference.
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
        // Library resolution yields project first, so the first occurrence of an
        // id wins and project skills shadow workspace ones.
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

/// Overlay customized fields on a fresh definition. Missing serialized values
/// are overrides too: clearing an optional field must not restore its default.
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
    resolved.edited_keys = stored.edited_keys.clone();
    Ok(())
}

/// Whether a stored agent snapshot already says what a fresh resolution says.
/// Compared through their serialized form because `AgentSnapshot` carries an
/// inline-schema-bearing shape that cannot derive `Eq`.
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

/// Insert a host execution and point its job at it, in one transaction.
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
    // An issue-owned host hangs off its issue; a thread-owned one has no issue to
    // hang off, so it is anchored to the project instead.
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

/// Returns the id of the event it inserted, which for a push-carrying event is
/// also the delivery's identity: it is what the stamped rows point at, and
/// therefore the one handle that can undo the delivery whole.
/// What a stored transcript event delivers, recorded in its insert's own
/// transaction so the delivery and its carrying event commit together.
pub(super) enum Carries<'a> {
    Nothing,
    /// Attention pushes, stamped delivered by the event.
    Pushes(&'a [crate::orchestrator::attention_push::PushReceipt]),
    /// A thread message a launch carried without a push, recorded in the
    /// operator-input ledger.
    ThreadMessage(&'a str),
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
    // Route the event INSERT to the run's owning replica (fail-closed): a team
    // run's transcript lives wholly in its synced DB, never private.
    let owning = cairn_core_base::storage::run_db_blocking({
        let dbs = orch.db.clone();
        let run_id = run_id.to_string();
        move || async move {
            cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    // CAIRN-1881: when this event carries attention pushes, stamp them delivered
    // in the same transaction as the event INSERT (atomic delivery seam).
    let pushes = match carries {
        Carries::Pushes(pushes) if !pushes.is_empty() => {
            insert_event_stamping_pushes(owning, event, pushes.to_vec())?;
            pushes
        }
        Carries::ThreadMessage(message_id) => {
            crate::transcripts::stream_store::insert_event_recording_thread_input(
                owning,
                event,
                message_id.to_string(),
            )?;
            &[]
        }
        Carries::Nothing | Carries::Pushes(_) => {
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

/// Store a user event in the transcript with an explicit turn_id.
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

/// Store the `user` event a launch carries thread message `message_id` on,
/// recording that message's operator-input delivery in the same transaction.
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

/// Store the cold-resume seed as a `user:seed` event (CAIRN-2534).
///
/// Same shape as a user event but with the namespaced `user:seed` type so the
/// digest renderer collapses it to one line and the frontend draws a divider
/// instead of a giant bubble. Stored ahead of the trigger's own `user` event so
/// the trigger stays a verbatim, visible user message.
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

/// Store a job's opening prompt as a `user:launch` event (CAIRN-3408).
///
/// Every path that seeds a fresh run's transcript with the prompt that job was
/// started on routes here: the node launch, an ephemeral agent call and its
/// restart, a sub-task, and a workflow invocation. None of that text was typed
/// by the operator — it is composed from the issue's resolved inputs, or written
/// by the agent that spawned the child — so it is stored under the namespaced
/// type rather than plain `user`, and no projection that renders `user` as a
/// person can reach it.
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

/// [`store_launch_event_with_turn`] against the run's current turn, for the
/// launch paths that create their turn after seeding the transcript.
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

/// Store a Cairn-synthesized resume nudge as a `user:continuation` event.
///
/// A resume that carries no operator content at all — no message, no queued
/// follow-up, no attention push — still needs a prompt to wake the agent, and
/// Cairn writes that prompt itself. Storing it under the namespaced
/// `user:continuation` type (the `user:seed` pattern) is what keeps every
/// downstream surface from attributing Cairn's own nudge to the operator: the
/// transcript projection collapses it to a marker line and the frontend draws
/// system framing instead of a "You" bubble.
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

/// Shared storage path for a user-slot transcript event (`user` and its
/// `user:seed` / `user:continuation` / `user:launch` siblings): build the
/// `TranscriptEvent` with the given `event_type` and persist it.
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
        raw: None,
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

/// Store a synthetic `tool_result` event in the transcript, attached to an
/// existing tool call by `tool_use_id` and `turn_id`.
///
/// Used by the slow-path (>45s) prompt resume to render the answer in place
/// under the originating Question (`write`) call, mirroring what the fast path
/// gets from the CLI's own tool_result. Written directly to the DB so it is not
/// affected by the host-interrupt suppression gate in the reader thread.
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

/// Complete a blocking write with its opaque task/answer payload, retaining the
/// outer batch report that was checkpointed before the producer could yield.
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
    let report = cairn_core_base::storage::run_db_blocking(move || async move {
        crate::callback::write_replay::complete_blocking_report(&db, &run, &tool, blocking).await
    })?;
    // The report renders as the client renders the same call answered inline:
    // led by its failure line, and an error whenever an item failed.
    let shown = cairn_common::delivery::change_result_text(&report);
    store_tool_result_event_with_resolution(
        orch,
        run_id,
        session_id,
        tool_use_id,
        &shown.text,
        is_error || shown.is_error,
        now,
        turn_id,
        resolution,
    )
}

/// Store a synthetic tool result with the canonical receipt that completed its ask.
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

/// Persist a single carrying event for drained attention pushes and stamp each
/// push delivered by it, atomically in the event-insert transaction
/// (CAIRN-1881). The rendered push text rides in `content`; recovery redelivers
/// only pushes whose carrying event never durably landed.
///
/// Returns the carrying event's id. The caller holds it until the launch reaches
/// a process, because until then this delivery may still have to be undone — see
/// [`crate::orchestrator::attention_push::revert_delivery`].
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
    // Empty operator projections still need a durable carrying event, without
    // creating a chat row. The resolved prompt remains in the event content.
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

    /// The shipped `thread.md` in miniature: the fence declaration is the part
    /// under test, and `tier: lg` resolves against the built-in preset defaults
    /// with no settings file.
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

        /// Run the ensure and return the execution id it settled on.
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

    /// A thread session job as `ensure_thread_session` creates it: `execution_id`
    /// NULL, agent `thread`, and the model override living on `jobs.model`.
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

    /// A thread session job minted with no model (an agent appending to a
    /// project's threads, a reopened thread) chooses one from its agent's
    /// allotment at its first launch, stores it, runs every turn on it with
    /// its stored launch options, and keeps it on later launches.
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

        // The host snapshot derives its selection from `jobs.model`; the turn
        // takes the stored effort with it.
        fx.ensure("j", SnapshotFreshness::Tracking).await;
        let agent = load_agent_config(&fx.orch, &fx.job("j").await)
            .unwrap()
            .unwrap();
        assert_eq!(
            agent.selection.as_ref().map(model_ref).as_deref(),
            Some("codex/gpt-5.6-sol")
        );
        assert_eq!(agent.extras.as_ref(), Some(&stored.extras));

        // A later launch keeps the stored choice, whatever the ladder says now.
        selection::serve_claude_and_codex(&fx.orch, selection::two_makers());
        select_job_model(&fx.orch, &fx.db, &fx.job("j").await).unwrap();
        assert_eq!(fx.orch.job_selection("j").unwrap().as_ref(), Some(&stored));

        // Historical launch options must not replace an explicit provider edit
        // simply because two providers use the same native model id.
        let mut stale_job = fx.job("j").await;
        let custom = crate::models::ModelSelection::new("custom", Model::new("gpt-5.6-sol"));
        seat_job_selection(&fx.orch, "j", &custom).await.unwrap();
        let agent =
            super::super::config_loading::load_launch_agent_config(&fx.orch, &mut stale_job)
                .unwrap()
                .unwrap();
        assert_eq!(agent.selection.as_ref(), Some(&custom));

        // Capture must also replace a predecessor model read before the edit,
        // so launch never combines its spelling with another provider's pin.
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

    /// A thread that already ran on a provider before it had a stored choice
    /// stays where it is rather than being moved mid-conversation.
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

    /// The acceptance criterion: the fence walk resolves for a thread run through
    /// exactly the path it uses for every other run, with no thread branch.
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

    /// The state the live threads are actually in: a synthetic host holding only
    /// the DELEGATED agent. The repair must happen in place, because the packets
    /// booked in that same snapshot have to survive it.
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
        // A continuation that loaded the predecessor model before the edit must
        // not overwrite the newer explicit provider when it eventually refreshes.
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

    /// An execution's snapshot is its reproducibility guarantee, so the ensure
    /// must never re-resolve one — even though the very same call re-resolves a
    /// thread's.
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

    /// Delegation's old behavior, preserved: a job with no agent of its own still
    /// gets a host to book packets in.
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

    /// Establishing the invariant is loud. Launching a turn after failing to
    /// establish it would move the failure out of the launch and into every `run`
    /// batch the turn makes, as an unresolvable fence.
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

    /// Keeping the invariant CURRENT is not loud. A stored snapshot is already a
    /// complete answer for the fence walk, so an agent definition that has moved
    /// out from under a live thread stops the tracking rather than the thread.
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

    /// The editor's entry point, addressed by job id: a thread configured before
    /// it has ever taken a turn has a snapshot to configure.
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
