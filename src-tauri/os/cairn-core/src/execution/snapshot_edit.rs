use cairn_db::turso::params;

use crate::models::AgentSnapshot;
use crate::orchestrator::Orchestrator;
use crate::sessions::queries::JobModelUpdate;
use cairn_core_base::storage::{LocalDb, RowExt};

pub async fn update_execution_agent(
    orch: &Orchestrator,
    execution_id: &str,
    agent_id: &str,
    agent_patch: serde_json::Value,
    actor: Option<&str>,
    verified_fence: Option<(crate::models::AgentReach, crate::models::AgentReach)>,
) -> Result<(), String> {
    let owning = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id).await?;
    let db: &LocalDb = owning.as_ref();

    let snapshot_lock = orch.execution_lock(execution_id);
    let snapshot_guard = snapshot_lock.lock().await;

    let mut snapshot = load_execution_snapshot(db, execution_id)
        .await?
        .ok_or("Execution has no snapshot")?;

    let patch = agent_patch
        .as_object()
        .ok_or("Agent patch must be an object")?;
    let mut normalized_snapshot = merge_agent_edit(snapshot.agents.get(agent_id), patch)?;

    let transition = fence_edit(snapshot.agents.get(agent_id), &normalized_snapshot);
    authorize_fence_edit(
        snapshot.agents.get(agent_id),
        &normalized_snapshot,
        verified_fence.as_ref() == Some(&transition),
    )?;

    let stored_selection = snapshot
        .agents
        .get(agent_id)
        .and_then(|agent| agent.selection.as_ref());
    let edited_pin = normalized_snapshot
        .selection
        .as_ref()
        .filter(|selection| stored_selection != Some(*selection));
    if let Some(selection) = edited_pin {
        let resolved = crate::execution::provider_change::resolve_model_edit(
            orch,
            Some(snapshot.trigger_context.project_id.as_str()),
            Some(selection.backend.as_str()),
            selection.model.as_str(),
        )?;
        normalized_snapshot.selection = Some(resolved);
    }

    let model_edit = normalized_snapshot
        .selection
        .clone()
        .filter(|selection| stored_selection != Some(selection));
    let changed = changed_keys(snapshot.agents.get(agent_id), &normalized_snapshot);
    normalized_snapshot.edited_keys.extend(changed);

    let edit = AgentEdit::between(
        execution_id,
        agent_id,
        snapshot.agents.get(agent_id),
        &normalized_snapshot,
        actor,
    );
    snapshot
        .agents
        .insert(agent_id.to_string(), normalized_snapshot.clone());
    let updated_json = snapshot.to_json()?;
    let job_ids = if model_edit.is_some() {
        load_agent_job_ids(db, execution_id, agent_id, &normalized_snapshot).await?
    } else {
        Vec::new()
    };

    let mut thread_pins = Vec::new();
    if let Some(selection) = model_edit.as_ref() {
        for job_id in &job_ids {
            let is_thread_session = db
                .query_text(
                    format!(
                        "SELECT id FROM jobs j WHERE id = ?1 AND j.thread_id IS NOT NULL AND {}",
                        crate::threads::SESSION_JOB_SHAPE
                    ),
                    (job_id.clone(),),
                )
                .await
                .map_err(|error| error.to_string())?
                .is_some();
            if is_thread_session {
                thread_pins.push((job_id.clone(), selection.model.to_string()));
            }
        }
    }
    update_agent_snapshot(db, execution_id, &updated_json, edit, &thread_pins).await?;
    drop(snapshot_guard);
    let thread_id = db
        .query_opt_text(
            "SELECT thread_id FROM jobs
              WHERE execution_id = ?1 AND thread_id IS NOT NULL AND parent_job_id IS NULL LIMIT 1",
            params![execution_id],
        )
        .await
        .map_err(|error| format!("Failed to read the execution's thread: {error}"))?;
    if let Some(thread_id) = thread_id {
        cairn_fleet::project_services::network::hold_to_thread_network(orch, &thread_id).await;
    }

    if let Some(selection) = model_edit.as_ref() {
        for job_id in &job_ids {
            let model = selection.model.as_str();
            let update = if thread_pins.iter().any(|(id, _)| id == job_id) {
                JobModelUpdate::AlreadySeated(model)
            } else {
                JobModelUpdate::Write(model)
            };
            crate::execution::provider_change::apply_for_job(
                orch,
                db,
                job_id,
                &selection.backend,
                update,
            )
            .await?;
        }
    }

    propagate_agent_changes_to_processes(
        orch,
        execution_id,
        agent_id,
        &normalized_snapshot,
        &job_ids,
    )
    .await;

    let change = crate::notify::execution_db_change_for_id(db, execution_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", change);

    Ok(())
}

pub(crate) fn merge_agent_edit(
    stored: Option<&AgentSnapshot>,
    patch: &serde_json::Map<String, serde_json::Value>,
) -> Result<AgentSnapshot, String> {
    let mut edited = crate::models::merge_agent_patch(stored, patch)?;
    let explicit_fence = patch.get("fence").is_some_and(|value| !value.is_null());
    if !explicit_fence && (edited.sandbox.is_some() || edited.on_escape.is_some()) {
        edited.fence = Some(crate::models::Fence::from_legacy(
            edited.sandbox.take(),
            edited.on_escape.take(),
        ));
    }
    Ok(edited)
}

pub async fn inspect_fence_edit(
    orch: &Orchestrator,
    execution_id: &str,
    agent_id: &str,
    agent_patch: &serde_json::Value,
) -> Result<(crate::models::AgentReach, crate::models::AgentReach), String> {
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id).await?;
    let snapshot = load_execution_snapshot(&db, execution_id)
        .await?
        .ok_or("Execution has no snapshot")?;
    let stored = snapshot.agents.get(agent_id);
    let patch = agent_patch
        .as_object()
        .ok_or("Agent patch must be an object")?;
    let edited = merge_agent_edit(stored, patch)?;
    Ok(fence_edit(stored, &edited))
}

fn fence_edit(
    stored: Option<&AgentSnapshot>,
    edited: &AgentSnapshot,
) -> (crate::models::AgentReach, crate::models::AgentReach) {
    (
        stored.map(AgentSnapshot::reach).unwrap_or_default(),
        edited.reach(),
    )
}

pub(crate) fn authorize_fence_edit(
    stored: Option<&AgentSnapshot>,
    edited: &AgentSnapshot,
    operator_authorized: bool,
) -> Result<(), String> {
    let (previous, next) = fence_edit(stored, edited);
    if !operator_authorized && next.widens(&previous) {
        return Err(crate::models::Fence::WIDENING_REFUSAL.into());
    }
    Ok(())
}

async fn load_agent_job_ids(
    db: &LocalDb,
    execution_id: &str,
    agent_id: &str,
    agent: &AgentSnapshot,
) -> Result<Vec<String>, String> {
    let execution_id = execution_id.to_string();
    let agent_id = agent_id.to_string();
    let jobs = db
        .read(|conn| {
            let execution_id = execution_id.clone();
            let agent_id = agent_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id, status, current_session_id, recipe_node_id FROM jobs
                             WHERE execution_id = ?1 AND agent_config_id = ?2",
                        params![execution_id.as_str(), agent_id.as_str()],
                    )
                    .await?;
                let mut result = Vec::new();
                while let Some(row) = rows.next().await? {
                    result.push((
                        row.text(0)?,
                        row.text(1)?,
                        row.opt_text(2)?,
                        row.opt_text(3)?,
                    ));
                }
                Ok(result)
            })
        })
        .await
        .map_err(|error| format!("Failed to load jobs for provider change: {error}"))?;

    let mut applicable = Vec::new();
    for (job_id, status, session_id, node) in jobs {
        let packet = task_packet(db, &execution_id, node.as_deref()).await?;
        if agent.selection_for_node(packet.as_ref()).is_none() {
            continue;
        }
        if status != "complete" && status != "failed" {
            applicable.push(job_id);
            continue;
        }
        let Some(session_id) = session_id else {
            continue;
        };
        let session_status = db
            .query_text("SELECT status FROM sessions WHERE id = ?1", (session_id,))
            .await
            .map_err(|error| format!("Failed to read a job's session status: {error}"))?;
        if session_status.as_deref() == Some("open") {
            applicable.push(job_id);
        }
    }
    Ok(applicable)
}

async fn propagate_agent_changes_to_processes(
    orch: &Orchestrator,
    execution_id: &str,
    agent_id: &str,
    agent_snapshot: &AgentSnapshot,
    model_jobs: &[String],
) {
    if agent_snapshot.selection.is_none() && agent_snapshot.fence.is_none() {
        return;
    }

    let owning = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());
    let job_sessions = match load_agent_job_sessions(&owning, execution_id, agent_id).await {
        Ok(rows) => rows,
        Err(e) => {
            log::warn!("Failed to query jobs for agent propagation: {e}");
            return;
        }
    };
    let process_state = &orch.process_state;

    for (job_id, session_id) in job_sessions {
        let Some(session_id) = session_id else {
            continue;
        };
        let Some(run_id) = process_state.find_process_by_session(&session_id) else {
            continue;
        };

        let session_backend = crate::sessions::queries::get(&owning, &session_id)
            .await
            .ok()
            .map(|session| session.backend);
        if let Some(selection) = agent_snapshot
            .selection
            .as_ref()
            .filter(|_| model_jobs.contains(&job_id))
            .filter(|selection| session_backend.as_deref() == Some(selection.backend.as_str()))
        {
            let model_str = selection.model.to_string();
            if let Err(e) =
                crate::backends::stdin::send_set_model(process_state, &run_id, &model_str)
            {
                log::warn!(
                    "Failed to propagate model to job {}: {}",
                    &job_id[..job_id.len().min(8)],
                    e
                );
            }
        }

        let perms =
            crate::backends::AgentPermissions::new(agent_snapshot.fence.unwrap_or_default());
        let mode = perms.to_legacy_str();
        if let Err(e) =
            crate::backends::stdin::send_set_permission_mode(process_state, &run_id, mode)
        {
            log::warn!(
                "Failed to propagate permissions to job {}: {}",
                &job_id[..job_id.len().min(8)],
                e
            );
        }
    }
}

async fn task_packet(
    db: &LocalDb,
    execution_id: &str,
    node: Option<&str>,
) -> Result<Option<cairn_domain::DelegatedWorkPacket>, String> {
    let Some(node) = node else {
        return Ok(None);
    };
    let execution_id = execution_id.to_string();
    let node = node.to_string();
    db.read(|conn| {
        let execution_id = execution_id.clone();
        let node = node.clone();
        Box::pin(async move {
            cairn_workflow::delegated_packets::find_by_node(conn, &execution_id, &node).await
        })
    })
    .await
    .map_err(|error| format!("Failed to read delegated task: {error}"))
}

pub async fn sync_pending_recipe_models(
    db: &LocalDb,
    execution_id: &str,
    snapshot: &crate::models::ExecutionSnapshot,
) -> Result<(), String> {
    let execution_id = execution_id.to_string();
    let agents = snapshot.agents.clone();
    db.write(|conn| {
        let execution_id = execution_id.clone();
        let agents = agents.clone();
        Box::pin(async move {
            let mut jobs = Vec::new();
            {
                let mut rows = conn
                    .query(
                        "SELECT id, agent_config_id, recipe_node_id FROM jobs
                         WHERE execution_id = ?1 AND status = 'pending' AND agent_config_id IS NOT NULL",
                        params![execution_id.as_str()],
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    jobs.push((row.text(0)?, row.text(1)?, row.opt_text(2)?));
                }
            }
            for (job_id, agent_id, node_id) in jobs {
                let Some(agent) = agents.get(&agent_id) else {
                    continue;
                };
                if agent.selection.is_none() {
                    continue;
                }
                let packet = match node_id {
                    Some(node) => cairn_workflow::delegated_packets::find_by_node(conn, &execution_id, &node).await?,
                    None => None,
                };
                if let Some(selection) = agent.selection_for_node(packet.as_ref()) {
                    cairn_db::db_records::edit_job_model_conn(
                        conn,
                        &job_id,
                        selection.model.as_str(),
                        chrono::Utc::now().timestamp(),
                    )
                    .await?;
                }
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("Failed to sync pending recipe models: {error}"))
}

#[doc(hidden)]
pub async fn load_execution_snapshot(
    db: &LocalDb,
    execution_id: &str,
) -> Result<Option<crate::models::ExecutionSnapshot>, String> {
    let execution_id = execution_id.to_string();
    db.read(|conn| {
        let execution_id = execution_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT snapshot FROM executions WHERE id = ?1",
                    params![execution_id.as_str()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let Some(json) = row.opt_text(0)? else {
                return Ok(None);
            };
            crate::config::snapshot_migrate::load_conn(conn, &execution_id, &json)
                .await
                .map(Some)
        })
    })
    .await
    .map_err(|e| format!("Failed to load execution: {e}"))
}

#[derive(Clone)]
struct AgentEdit {
    id: String,
    execution_id: String,
    agent_id: String,
    actor: Option<String>,
    changed: String,
    before: String,
    after: String,
}

impl AgentEdit {
    fn between(
        execution_id: &str,
        agent_id: &str,
        before: Option<&AgentSnapshot>,
        after: &AgentSnapshot,
        actor: Option<&str>,
    ) -> Option<Self> {
        let changed = changed_keys(before, after);
        if changed.is_empty() {
            return None;
        }
        let models = |agent: Option<&AgentSnapshot>| {
            serde_json::json!({
                "models": agent.map(|agent| &agent.models),
                "selection": agent.and_then(|agent| agent.selection.as_ref()),
            })
            .to_string()
        };
        Some(Self {
            id: cairn_common::ids::mint_child(execution_id),
            execution_id: execution_id.to_string(),
            agent_id: agent_id.to_string(),
            actor: actor.map(str::to_string),
            changed: serde_json::to_string(&changed).unwrap_or_else(|_| "[]".to_string()),
            before: models(before),
            after: models(Some(after)),
        })
    }
}

#[doc(hidden)]
pub fn changed_keys(before: Option<&AgentSnapshot>, after: &AgentSnapshot) -> Vec<String> {
    let object = |agent: Option<&AgentSnapshot>| {
        agent
            .and_then(|agent| serde_json::to_value(agent).ok())
            .and_then(|value| value.as_object().cloned())
            .unwrap_or_default()
    };
    let (before, after) = (object(before), object(Some(after)));
    let keys: std::collections::BTreeSet<&String> = before.keys().chain(after.keys()).collect();
    keys.into_iter()
        .filter(|key| {
            !matches!(key.as_str(), "editedAt" | "editedKeys")
                && before.get(*key) != after.get(*key)
        })
        .cloned()
        .collect()
}

async fn update_agent_snapshot(
    db: &LocalDb,
    execution_id: &str,
    snapshot_json: &str,
    edit: Option<AgentEdit>,
    thread_pins: &[(String, String)],
) -> Result<(), String> {
    let thread_pins = thread_pins.to_vec();
    let execution_id = execution_id.to_string();
    let snapshot_json = snapshot_json.to_string();
    db.write(|conn| {
        let execution_id = execution_id.clone();
        let snapshot_json = snapshot_json.clone();
        let edit = edit.clone();
        let thread_pins = thread_pins.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE executions SET snapshot = ?1 WHERE id = ?2",
                params![snapshot_json.as_str(), execution_id.as_str()],
            )
            .await?;
            for (job_id, model) in thread_pins {
                cairn_db::db_records::edit_job_model_conn(
                    conn,
                    &job_id,
                    &model,
                    chrono::Utc::now().timestamp(),
                )
                .await?;
            }
            if let Some(edit) = edit {
                conn.execute(
                    "INSERT INTO execution_agent_edits
                       (id, execution_id, agent_id, created_at, actor, changed, before, after)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    params![
                        edit.id.as_str(),
                        edit.execution_id.as_str(),
                        edit.agent_id.as_str(),
                        chrono::Utc::now().timestamp(),
                        edit.actor.as_deref(),
                        edit.changed.as_str(),
                        edit.before.as_str(),
                        edit.after.as_str()
                    ],
                )
                .await?;
            }

            Ok(())
        })
    })
    .await
    .map_err(|e| format!("Failed to update snapshot: {e}"))
}

async fn load_agent_job_sessions(
    db: &LocalDb,
    execution_id: &str,
    agent_id: &str,
) -> Result<Vec<(String, Option<String>)>, String> {
    let execution_id = execution_id.to_string();
    let agent_id = agent_id.to_string();
    db.read(|conn| {
        let execution_id = execution_id.clone();
        let agent_id = agent_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, current_session_id
                     FROM jobs
                     WHERE execution_id = ?1
                       AND agent_config_id = ?2
                       AND status NOT IN ('complete', 'failed')",
                    params![execution_id.as_str(), agent_id.as_str()],
                )
                .await?;
            let mut jobs = Vec::new();
            while let Some(row) = rows.next().await? {
                jobs.push((row.text(0)?, row.opt_text(1)?));
            }
            Ok(jobs)
        })
    })
    .await
    .map_err(|e| e.to_string())
}
