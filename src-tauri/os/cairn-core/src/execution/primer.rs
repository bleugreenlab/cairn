use std::collections::HashSet;
use std::sync::Arc;

use cairn_common::ids;
use cairn_config::allotment::AllotmentEntry;
use cairn_db::storage::{QueryConn, TrackedConnection};
use cairn_db::turso::params;
use cairn_session::agent_process::stream::TranscriptJson;
use serde::Deserialize;
use serde_json::Value;

use crate::agent_process::stream::TranscriptEvent;
use crate::backends::SessionStart;
use crate::models::{BranchTarget, ExecutionChoice, ExecutionRequest, ExecutionSnapshot, Job};
use crate::models::{RunStatus, TurnStartReason, TurnState};
use crate::orchestrator::Orchestrator;
use crate::transcripts::stream_store::{insert_event_conn, EventInsert};
use crate::transcripts::{is_relayed_input, LAUNCH_EVENT_TYPE, RELAYED_INPUT_KEY};
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

const SCHEMA_VERSION: u64 = 1;
const START_MODE: &str = "seeded";
const REASONING_KEYS: [&str; 2] = ["reasoning_details", "reasoningDetails"];

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PrimerInput {
    pub sha256: String,
    pub content: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Document {
    schema_version: u64,
    events: Vec<Value>,
}

#[derive(Debug, Clone)]
pub struct Primer {
    events: Vec<TranscriptEvent>,
}

impl PrimerInput {
    pub fn check(&self) -> Result<Primer, String> {
        let measured = crate::orchestrator::session::sha256_hex(&self.content);
        if measured != self.sha256 {
            return Err(format!(
                "primer: the content's sha256 is {measured}, not the declared {}",
                self.sha256
            ));
        }
        let document: Document = serde_json::from_str(&self.content)
            .map_err(|error| format!("primer: the content does not parse: {error}"))?;
        if document.schema_version != SCHEMA_VERSION {
            return Err(format!(
                "primer: schemaVersion {} is not supported; this runner reads {SCHEMA_VERSION}",
                document.schema_version
            ));
        }
        let events = document
            .events
            .iter()
            .enumerate()
            .map(|(index, value)| {
                read_event(value).map_err(|error| format!("primer: event {index}: {error}"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        check_conversation(&events)?;
        Ok(Primer { events })
    }
}

fn is_user_input(event_type: &str) -> bool {
    event_type == "user" || event_type == LAUNCH_EVENT_TYPE
}

fn read_event(value: &Value) -> Result<TranscriptEvent, String> {
    let mut event: TranscriptEvent =
        serde_json::from_value(value.clone()).map_err(|error| error.to_string())?;
    let known = serde_json::to_value(&event).map_err(|error| error.to_string())?;
    if let Some(key) = value.as_object().and_then(|given| {
        given
            .iter()
            .find(|(key, value)| !value.is_null() && known.get(key.as_str()).is_none())
            .map(|(key, _)| key)
    }) {
        return Err(format!("`{key}` is not a transcript event field"));
    }
    event.raw = conversation_raw(&event);
    event.thinking_ms = None;
    event.queued_message_id = None;
    Ok(event)
}

fn conversation_raw(event: &TranscriptEvent) -> Option<Value> {
    let raw = event.raw.as_ref()?;
    if is_user_input(&event.event_type) {
        let relayed = is_relayed_input(Some(raw))
            .then_some(true)
            .or_else(|| raw.get(RELAYED_INPUT_KEY).and_then(Value::as_bool))?;
        return Some(serde_json::json!({ RELAYED_INPUT_KEY: relayed }));
    }
    REASONING_KEYS.iter().find_map(|key| {
        let reasoning = raw.get(key).filter(|value| !value.is_null())?;
        Some(serde_json::json!({ *key: reasoning }))
    })
}

fn has_text(text: Option<&str>) -> bool {
    text.is_some_and(|text| !text.trim().is_empty())
}

fn check_conversation(events: &[TranscriptEvent]) -> Result<(), String> {
    let (Some(first), Some(last)) = (events.first(), events.last()) else {
        return Err("primer: `events` is empty".to_string());
    };
    let mut used: HashSet<&str> = HashSet::new();
    let mut open: Vec<&str> = Vec::new();
    for (index, event) in events.iter().enumerate() {
        let refuse = |why: String| Err(format!("primer: event {index}: {why}"));
        let event_type = event.event_type.as_str();
        if event.parent_tool_use_id.is_some() {
            return refuse("`parentToolUseId` marks a sub-agent's event, which is not part of the conversation".into());
        }
        let uses = event.tool_uses.as_deref().unwrap_or_default();
        if event_type != "assistant" && !uses.is_empty() {
            return refuse(format!(
                "only an assistant event carries `toolUses`, not `{event_type}`"
            ));
        }
        if event_type != "tool_result" {
            if event.tool_use_id.is_some() || event.tool_result.is_some() {
                return refuse(format!(
                    "only a tool_result event carries `toolUseId` or `toolResult`, not `{event_type}`"
                ));
            }
            if let Some(id) = open.first() {
                return refuse(format!(
                    "tool use `{id}` has no result before this `{event_type}` event"
                ));
            }
        }
        match event_type {
            _ if is_user_input(event_type) => {
                if !has_text(event.content.as_deref()) {
                    return refuse("user input has no `content`".into());
                }
            }
            "assistant" => {
                if uses.is_empty() && !has_text(event.content.as_deref()) {
                    return refuse("an assistant message needs `content` or `toolUses`".into());
                }
                for tool in uses {
                    if tool.id.trim().is_empty() || tool.name.trim().is_empty() {
                        return refuse("a tool use needs an `id` and a `name`".into());
                    }
                    if !used.insert(&tool.id) {
                        return refuse(format!("tool use id `{}` is used twice", tool.id));
                    }
                    open.push(&tool.id);
                }
            }
            "tool_result" => {
                let Some(id) = event.tool_use_id.as_deref() else {
                    return refuse("a tool_result needs a `toolUseId`".into());
                };
                if event.tool_result.is_none() {
                    return refuse(format!("the result of tool use `{id}` has no `toolResult`"));
                }
                let Some(position) = open.iter().position(|open| *open == id) else {
                    return refuse(format!(
                        "the result for `{id}` matches no unanswered tool use before it"
                    ));
                };
                open.remove(position);
            }
            other => {
                return refuse(format!(
                    "`{other}` is not an allowed eventType; use user, {LAUNCH_EVENT_TYPE}, assistant or tool_result"
                ));
            }
        }
    }
    if let Some(id) = open.first() {
        return Err(format!("primer: tool use `{id}` has no result"));
    }
    if !is_user_input(&first.event_type) {
        return Err(format!(
            "primer: the first event must be user input, not `{}`",
            first.event_type
        ));
    }
    if last.event_type != "assistant" {
        return Err(format!(
            "primer: the last event must be an assistant message, not `{}`",
            last.event_type
        ));
    }
    Ok(())
}

fn require_replaying_provider(backend: &str) -> Result<(), String> {
    if crate::backends::backend_for_name(Some(backend)).replays_stored_transcript() {
        return Ok(());
    }
    Err(format!(
        "primer: `{backend}` does not rebuild its conversation from Cairn's stored transcript, so it would never see the primer. Name a custom endpoint or another HTTP provider's model in `execution.models`."
    ))
}

fn require_replaying_models(models: &[AllotmentEntry]) -> Result<(), String> {
    models.iter().try_for_each(|entry| match entry {
        AllotmentEntry::Model(selection) => require_replaying_provider(&selection.backend),
        AllotmentEntry::Pool(_) => Ok(()),
    })
}

fn owner_models(
    snapshot: &ExecutionSnapshot,
    default_models: &[AllotmentEntry],
) -> Result<Vec<AllotmentEntry>, String> {
    let config = snapshot
        .declarative_owner()
        .and_then(|owner| snapshot.recipe.nodes.iter().find(|node| node.id == owner))
        .and_then(|node| node.agent_config.as_ref())
        .ok_or("primer: this execution has no owner agent to receive it")?;
    let agent = config
        .agent_config_id
        .as_ref()
        .and_then(|id| snapshot.agents.get(id));
    if let Some(pin) = agent.and_then(|agent| agent.selection_for_node(None)) {
        return Ok(vec![AllotmentEntry::Model(pin.clone())]);
    }
    Ok(crate::execution::model_selection::effective_allotment(
        config.models.as_deref(),
        agent.map_or(&[][..], |agent| agent.models.as_slice()),
        default_models,
    ))
}

pub async fn check_primer_for_launch(
    orch: &Orchestrator,
    project_id: &str,
    request: &ExecutionRequest,
    branch_target: Option<BranchTarget>,
) -> Result<(), String> {
    if let Some(ExecutionChoice::Value(named)) = &request.settings.models {
        require_replaying_models(named)?;
    }
    let (_, snapshot) = crate::execution::recipe::prepare_issue_launch(
        orch,
        None,
        project_id,
        request,
        branch_target,
        None,
        None,
    )
    .await?;
    let defaults = orch.effective_models(Some(project_id))?.default_models;
    require_replaying_models(&owner_models(&snapshot, &defaults)?)
}

pub async fn create_jobs_for_execution_primed(
    orch: &Orchestrator,
    execution_id: &str,
    primer: &Primer,
) -> Result<Vec<Job>, String> {
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id)
        .await
        .map_err(|error| error.to_string())?;
    let defaults = crate::execution::creation::project_default_branches(&orch.config_dir);
    let execution_id = execution_id.to_string();
    db.write(|conn| {
        let defaults = defaults.clone();
        let execution_id = execution_id.clone();
        let primer = primer.clone();
        Box::pin(async move {
            let jobs = crate::execution::advancement::create_jobs_for_execution_conn(
                conn,
                &*defaults,
                &execution_id,
            )
            .await?;
            store_conn(conn, &execution_id, &primer).await?;
            Ok(jobs)
        })
    })
    .await
    .map_err(|error| format!("Failed to create jobs with a primer: {error}"))
}

async fn store_conn(conn: &TrackedConnection, execution_id: &str, primer: &Primer) -> DbResult<()> {
    let snapshot = cairn_workflow::inputs::load_execution_snapshot_conn(conn, execution_id).await?;
    let owner = snapshot
        .as_ref()
        .and_then(ExecutionSnapshot::declarative_owner)
        .ok_or_else(|| DbError::internal(format!("execution {execution_id} has no owner")))?;
    let mut rows = conn
        .query(
            "SELECT id, issue_id, project_id, current_session_id FROM jobs
              WHERE execution_id = ?1 AND recipe_node_id = ?2 AND current_session_id IS NOT NULL",
            params![execution_id, owner],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Err(DbError::internal(format!(
            "execution {execution_id}'s owner has no job with a session"
        )));
    };
    let (job_id, issue_id, project_id, session_id) =
        (row.text(0)?, row.opt_text(1)?, row.text(2)?, row.text(3)?);
    drop(rows);

    // WHY: readers find a job's newest run by whole-second `created_at`, so the primer must sort
    // before a launch in the same second.
    let at = chrono::Utc::now().timestamp() as i32 - 1;
    let run_id = ids::mint_child(&job_id);
    conn.execute(
        "INSERT INTO runs (
            id, issue_id, project_id, job_id, session_id, status, start_mode,
            exited_at, created_at, updated_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8, ?8)",
        params![
            run_id.as_str(),
            issue_id.as_deref(),
            project_id.as_str(),
            job_id.as_str(),
            session_id.as_str(),
            RunStatus::Exited.to_string(),
            START_MODE,
            at
        ],
    )
    .await?;
    let turn_id = ids::mint_child(&job_id);
    conn.execute(
        "INSERT INTO turns (
            id, session_id, run_id, job_id, sequence, state, start_reason,
            created_at, started_at, ended_at, updated_at
         ) VALUES (?1, ?2, ?3, ?4, 1, ?5, ?6, ?7, ?7, ?7, ?7)",
        params![
            turn_id.as_str(),
            session_id.as_str(),
            run_id.as_str(),
            job_id.as_str(),
            TurnState::Complete.to_string(),
            TurnStartReason::Seeded.to_string(),
            at
        ],
    )
    .await?;
    for event in &primer.events {
        let mut event = event.clone();
        event.session_id = Some(session_id.clone());
        let event_type = event.event_type.clone();
        insert_event_conn(
            conn,
            &EventInsert {
                id: ids::mint_child(&run_id),
                run_id: run_id.clone(),
                session_id: Some(session_id.clone()),
                timestamp: at,
                selected_model: None,
                event_type,
                data: event.observed().to_event_json(),
                parent_tool_use_id: None,
                created_at: at,
                input_tokens: None,
                cache_read_tokens: None,
                cache_create_tokens: None,
                output_tokens: None,
                thinking_tokens: None,
                turn_id: Some(turn_id.clone()),
                cost_usd: None,
            },
        )
        .await?;
    }
    Ok(())
}

pub(crate) async fn primed_start_conn(
    conn: &TrackedConnection,
    session_id: &str,
    backend: &str,
) -> DbResult<Option<SessionStart>> {
    let primed = conn
        .query_first_row(
            concat!(
                "SELECT 1 FROM turns t WHERE t.session_id = ?1 AND ",
                cairn_db::primer_turn_sql!("t"),
                " LIMIT 1"
            ),
            params![session_id],
        )
        .await?
        .is_some();
    if !primed {
        return Ok(None);
    }
    require_replaying_provider(backend).map_err(DbError::Row)?;
    Ok(Some(SessionStart::Resume {
        session_id: session_id.to_string(),
        backend_id: session_id.to_string(),
    }))
}

pub(crate) async fn primed_start(
    db: Arc<LocalDb>,
    session_id: String,
    backend: String,
) -> Result<Option<SessionStart>, String> {
    db.read(|conn| {
        let (session_id, backend) = (session_id.clone(), backend.clone());
        Box::pin(async move { primed_start_conn(conn, &session_id, &backend).await })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(crate) fn awaits_first_system_prompt(db: &Arc<LocalDb>, session_id: &str) -> bool {
    let (db, session_id) = (db.clone(), session_id.to_string());
    cairn_core_base::storage::run_db_blocking(move || async move {
        db.query_opt_i64(
            concat!(
                "SELECT 1 FROM turns t WHERE t.session_id = ?1 AND ",
                cairn_db::primer_turn_sql!("t"),
                " AND NOT EXISTS (SELECT 1 FROM events e WHERE e.session_id = ?1
                                    AND e.event_type = 'system:prompt') LIMIT 1"
            ),
            (session_id,),
        )
        .await
        .map_err(|error| error.to_string())
    })
    .unwrap_or_else(|error| {
        log::warn!("Could not read whether a primed session has its system prompt: {error}");
        None
    })
    .is_some()
}
