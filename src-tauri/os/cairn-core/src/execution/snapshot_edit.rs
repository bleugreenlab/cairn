//! Canonical execution-snapshot agent-edit pipeline.
//!
//! Both the Tauri `update_execution_agent` command and the
//! `cairn://p/PROJECT/NUMBER/executions/{seq}` resource patch call
//! [`update_execution_agent`], so a URI edit and a UI edit are byte-for-byte the
//! same operation: load the snapshot, store the edited agent, write it back
//! (plus a pinned model on non-terminal jobs),
//! and propagate fence/model to any live session. The honest timing model: fence
//! reaches a live session immediately, model and prompt on the next turn.
//!
//! An edited prompt needs nothing propagated. Every backend reassembles the whole
//! instruction stack on every process spawn, resume included — Claude writes it to
//! the file it passes as `--system-prompt-file` next to `--resume`, Codex puts it
//! in `thread/resume`'s own `baseInstructions` — so the next turn of the existing
//! session runs under the edit. This used to flag those jobs to rotate to a fresh
//! session instead, which discarded a live conversation to deliver something the
//! resume was already carrying (CAIRN-4618).

use cairn_db::turso::params;

use crate::models::AgentSnapshot;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

/// Apply an edited agent snapshot to a stored execution snapshot and propagate
/// the change. The single source of truth shared by the Tauri command and the
/// execution-snapshot resource patch.
///
/// An edit that changes anything is recorded in `execution_agent_edits`, in
/// the same write as the snapshot, so a live override of a step's allotment is
/// a fact the recipe-resolution records can be joined to. `actor` is the
/// editing node or thread, `operator` for the app, `None` for the CLI.
pub async fn update_execution_agent(
    orch: &Orchestrator,
    execution_id: &str,
    agent_id: &str,
    agent_patch: serde_json::Value,
    actor: Option<&str>,
    verified_fence: Option<(crate::models::Fence, crate::models::Fence)>,
) -> Result<(), String> {
    let owning = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id).await?;
    let db: &LocalDb = owning.as_ref();

    // Serialize this snapshot read-modify-write with every other writer of the
    // execution's snapshot: delegated-packet persistence and settlement, and
    // advancement's DAG reduction. Held through the write only — provider
    // changes and live-session propagation below run outside it.
    let snapshot_lock = orch.execution_lock(execution_id);
    let snapshot_guard = snapshot_lock.lock().await;

    let mut snapshot = load_execution_snapshot(db, execution_id)
        .await?
        .ok_or("Execution has no snapshot")?;

    // The edit is stored as made: a pin runs verbatim on the agent's jobs, and
    // an allotment is what a node that has not launched yet will select
    // within. A job that already launched keeps the selection it stored.
    let patch = agent_patch
        .as_object()
        .ok_or("Agent patch must be an object")?;
    let mut normalized_snapshot = merge_agent_edit(snapshot.agents.get(agent_id), patch)?;

    let transition = fence_edit(snapshot.agents.get(agent_id), &normalized_snapshot);
    authorize_fence_edit(
        snapshot.agents.get(agent_id),
        &normalized_snapshot,
        verified_fence == Some(transition),
    )?;

    // A pin the edit changes is stored as the catalog spells it, which is what
    // its jobs will be launched with. One the edit keeps is not a model edit,
    // and is not resolved again: a prompt edit must not be refused because the
    // agent's provider has since stopped listing its model.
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

    // Only actual value changes customize the snapshot. Keep earlier overrides,
    // and derive metadata server-side rather than trusting caller assertions.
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
    let model = normalized_snapshot
        .selection
        .as_ref()
        .map(|s| s.model.to_string());

    let job_ids = load_agent_job_ids(db, execution_id, agent_id).await?;

    let mut thread_pins = Vec::new();
    if let Some(selection) = normalized_snapshot.selection.as_ref() {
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
                thread_pins.push((job_id.clone(), agent_id.to_string(), selection.clone()));
            }
        }
    }
    update_agent_snapshot(db, execution_id, &updated_json, edit, &thread_pins).await?;
    drop(snapshot_guard);

    if let Some(selection) = normalized_snapshot.selection.as_ref() {
        for job_id in job_ids {
            crate::execution::provider_change::apply_for_job(
                orch,
                db,
                &job_id,
                &selection.backend,
                model.as_deref(),
            )
            .await?;
        }
    }

    propagate_agent_changes_to_processes(orch, execution_id, agent_id, &normalized_snapshot).await;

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

/// Resolve the exact transition a snapshot edit would make. The apply path
/// still reads it again under the snapshot lock before persisting the edit.
pub async fn inspect_fence_edit(
    orch: &Orchestrator,
    execution_id: &str,
    agent_id: &str,
    agent_patch: &serde_json::Value,
) -> Result<(crate::models::Fence, crate::models::Fence), String> {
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
) -> (crate::models::Fence, crate::models::Fence) {
    (
        stored.and_then(|agent| agent.fence).unwrap_or_default(),
        edited.fence.unwrap_or_default(),
    )
}

pub(crate) fn authorize_fence_edit(
    stored: Option<&AgentSnapshot>,
    edited: &AgentSnapshot,
    operator_authorized: bool,
) -> Result<(), String> {
    let (previous, next) = fence_edit(stored, edited);
    if !operator_authorized && next.widens(previous) {
        return Err(crate::models::Fence::WIDENING_REFUSAL.into());
    }
    Ok(())
}

/// The jobs an edit of this agent applies to: every job still working, plus any
/// job whose current session is still open. A job can reach a terminal status
/// while its session stays warm and resumable, and that session must launch
/// under the edited model rather than the one it was created with.
async fn load_agent_job_ids(
    db: &LocalDb,
    execution_id: &str,
    agent_id: &str,
) -> Result<Vec<String>, String> {
    let execution_id = execution_id.to_string();
    let agent_id = agent_id.to_string();
    let jobs: Vec<(String, String, Option<String>)> = db
        .read(|conn| {
            let execution_id = execution_id.clone();
            let agent_id = agent_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id, status, current_session_id FROM jobs
                             WHERE execution_id = ?1 AND agent_config_id = ?2",
                        params![execution_id.as_str(), agent_id.as_str()],
                    )
                    .await?;
                let mut result = Vec::new();
                while let Some(row) = rows.next().await? {
                    result.push((row.text(0)?, row.text(1)?, row.opt_text(2)?));
                }
                Ok(result)
            })
        })
        .await
        .map_err(|error| format!("Failed to load jobs for provider change: {error}"))?;

    let mut applicable = Vec::new();
    for (job_id, status, session_id) in jobs {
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

/// Push fence/model changes to any live session running this agent. Fence lands
/// immediately (`set_permission_mode`); model rotates onto the next turn
/// (`set_model`). Best-effort: a missing or dead session is simply skipped.
async fn propagate_agent_changes_to_processes(
    orch: &Orchestrator,
    execution_id: &str,
    agent_id: &str,
    agent_snapshot: &AgentSnapshot,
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
        // Only the process's own provider can accept its native model id.
        // A cross-provider successor has no process until Continue.
        if let Some(selection) = agent_snapshot
            .selection
            .as_ref()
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

pub(crate) async fn load_execution_snapshot(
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

/// One recorded edit: which snapshot keys changed, and the agent's allotment
/// and pin before and after.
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
    /// The edit from `before` to `after`, or `None` when nothing changed.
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

/// The snapshot keys whose values differ, the server's edit stamp aside.
fn changed_keys(before: Option<&AgentSnapshot>, after: &AgentSnapshot) -> Vec<String> {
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

/// Persist the edited snapshot itself, and the record of the edit.
///
/// A thread's pin commits with the edited snapshot and audit record before
/// the shared provider-change operation closes the old session and records
/// the successor and boundary. No new provider process starts until Continue.
async fn update_agent_snapshot(
    db: &LocalDb,
    execution_id: &str,
    snapshot_json: &str,
    edit: Option<AgentEdit>,
    thread_pins: &[(String, String, crate::models::ModelSelection)],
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
            for (job_id, agent_id, selection) in thread_pins {
                crate::execution::jobs::seat_job_selection_conn(
                    conn,
                    &execution_id,
                    &job_id,
                    &agent_id,
                    &selection,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_patch_preserves_latest_prompt_and_previous_overrides() {
        let latest: AgentSnapshot = serde_json::from_value(serde_json::json!({
            "id": "thread", "name": "Thread", "description": "", "prompt": "Latest definition",
            "editedKeys": ["selection"]
        }))
        .unwrap();
        let patch = serde_json::json!({
            "providerAccount": {"account": "work"},
            "editedKeys": ["prompt"], "editedAt": 42
        });
        let mut after =
            crate::models::merge_agent_patch(Some(&latest), patch.as_object().unwrap()).unwrap();
        let changed = changed_keys(Some(&latest), &after);
        assert_eq!(changed, vec!["providerAccount"]);
        after.edited_keys.extend(changed);
        assert_eq!(after.prompt, "Latest definition");
        assert_eq!(
            after.edited_keys,
            ["providerAccount".to_string(), "selection".to_string()].into()
        );
        assert!(changed_keys(Some(&after), &after).is_empty());
    }
}
