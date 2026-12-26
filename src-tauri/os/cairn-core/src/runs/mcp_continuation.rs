use crate::config::mcp_servers::McpServerConfig;
use crate::config::mcp_servers::McpServerConfigExt;
use crate::gateway::McpCallOutcome;
use crate::models::question::{PromptAnswers, StoredAnswer};
use cairn_core_base::storage::{DbError, LocalDb, RowExt};
use cairn_db::turso::params;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, OnceLock, Weak};
use tokio::sync::Mutex;

#[doc(hidden)]
pub const MAX_MRTR_ROUNDS: u32 = 8;
pub const DEFAULT_CONTINUATION_TTL_MS: i64 =
    cairn_common::run_contract::RUN_BATCH_CEILING_MS as i64;

static DRIVE_LOCKS: OnceLock<Mutex<HashMap<String, Weak<Mutex<()>>>>> = OnceLock::new();

async fn drive_lock(wait_id: &str) -> Arc<Mutex<()>> {
    let locks = DRIVE_LOCKS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut locks = locks.lock().await;
    if let Some(lock) = locks.get(wait_id).and_then(Weak::upgrade) {
        return lock;
    }

    let lock = Arc::new(Mutex::new(()));
    locks.insert(wait_id.to_owned(), Arc::downgrade(&lock));
    lock
}

async fn dispatch_pending_operation(
    orch: &crate::orchestrator::Orchestrator,
    db: &LocalDb,
    wait_id: &str,
    state: &mut McpContinuationState,
    operation: PendingOperation,
) -> Result<(), String> {
    match operation {
        PendingOperation::ContinueTool {
            operation_id,
            input_responses,
            request_state,
        } => {
            let outcome = orch
                .mcp_gateway()
                .ok_or("MCP gateway is not available")?
                .call_tool_once(
                    &state.session_key,
                    &state.server,
                    &state.brokered("mcp continuation round").await?,
                    &state.tool,
                    state.arguments.clone(),
                    Some(input_responses),
                    request_state,
                    state.timeout_ms,
                    Some(&operation_id),
                    None,
                )
                .await?;
            apply_call_outcome(db, wait_id, state, outcome)?;
        }
        PendingOperation::UpdateTask {
            operation_id,
            task_id,
            input_responses,
        } => {
            orch.mcp_gateway()
                .ok_or("MCP gateway is not available")?
                .update_task(
                    &state.session_key,
                    &state.server,
                    &state.brokered("mcp task input").await?,
                    &task_id,
                    input_responses,
                    Some(&operation_id),
                )
                .await?;
            state.task_input_pending = false;
            schedule_next_poll(state, chrono::Utc::now().timestamp_millis())?;
        }
    }
    state.pending_operation = None;
    store(db, wait_id, state).await?;
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PendingOperation {
    ContinueTool {
        operation_id: String,
        input_responses: serde_json::Value,
        request_state: Option<String>,
    },
    UpdateTask {
        operation_id: String,
        task_id: String,
        input_responses: serde_json::Value,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct McpContinuationState {
    pub server: String,
    pub session_key: String,
    // WHY: Persist authored references, never resolved credentials. Expansion per
    // gateway call also picks up rotation between protocol rounds.
    pub config: McpServerConfig,
    pub tool: String,
    #[serde(default)]
    pub arguments: serde_json::Value,
    #[serde(default)]
    pub request_state: Option<String>,
    #[serde(default)]
    pub timeout_ms: Option<u32>,
    #[serde(default)]
    pub pending_operation: Option<PendingOperation>,
    #[serde(default)]
    pub pending_input_requests: Option<serde_json::Value>,
    #[serde(default)]
    pub task_input_pending: bool,
    #[serde(default)]
    pub mrtr_round: u32,
    #[serde(default)]
    pub pending_prompt_id: Option<String>,
    #[serde(default)]
    pub task: Option<McpTaskCoordinates>,
    #[serde(default)]
    pub next_poll_at_ms: Option<i64>,
    #[serde(default)]
    pub deadline_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

impl McpContinuationState {
    // WHY: Use the gateway's scoped server key to resolve the same credentials
    // the gateway will authenticate with.
    #[doc(hidden)]
    pub async fn brokered(
        &self,
        purpose: &str,
    ) -> Result<crate::security::BrokeredMcpConfig, String> {
        self.config.brokered(&self.server, purpose).await
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct McpTaskCoordinates {
    pub id: String,
    #[serde(default)]
    pub poll_interval_ms: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum PersistedCondition {
    McpContinuation { state: McpContinuationState },
}

#[derive(Debug, Clone, PartialEq)]
#[doc(hidden)]
pub enum AnswerClaim {
    Claimed {
        wait_id: String,
        answer: serde_json::Value,
    },
    AlreadyConsumed {
        wait_id: String,
    },
}

#[doc(hidden)]
pub async fn load(db: &LocalDb, wait_id: &str) -> Result<Option<McpContinuationState>, String> {
    let wait_id = wait_id.to_owned();
    db.read(|conn| {
        let wait_id = wait_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT condition_json FROM agent_waits WHERE id=?1",
                    params![wait_id],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            decode(&row.text(0)?)
                .map(|mut state| {
                    ensure_deadline(&mut state, chrono::Utc::now().timestamp_millis());
                    Some(state)
                })
                .map_err(DbError::internal)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[doc(hidden)]
pub async fn store(
    db: &LocalDb,
    wait_id: &str,
    state: &McpContinuationState,
) -> Result<bool, String> {
    validate(state)?;
    super::durable_suspend::store_condition(
        db,
        wait_id,
        &super::durable_suspend::Condition::McpContinuation {
            state: state.clone(),
        },
        state.deadline_ms,
    )
    .await
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct McpSchedule {
    pub(crate) due_at_ms: Option<i64>,
    pub(crate) next_poll_at_ms: Option<i64>,
    pub(crate) pending_prompt_id: Option<String>,
}

pub(crate) fn schedule(state: &McpContinuationState, deadline_ms: Option<i64>) -> McpSchedule {
    // WHY: A serialized Some(Null) means absent, matching the reference JSON predicate.
    let unasked_input = state
        .pending_input_requests
        .as_ref()
        .is_some_and(|requests| !requests.is_null())
        && state.pending_prompt_id.is_none();
    let immediately = state.arguments.get("__cairn_complete").is_some()
        || state.pending_operation.is_some()
        || unasked_input;
    let due_at_ms = if immediately {
        Some(0)
    } else {
        let poll = state
            .task
            .as_ref()
            .map(|_| state.next_poll_at_ms.unwrap_or(0));
        poll.into_iter().chain(deadline_ms).min()
    };
    McpSchedule {
        due_at_ms,
        next_poll_at_ms: state.next_poll_at_ms,
        pending_prompt_id: state.pending_prompt_id.clone(),
    }
}

#[doc(hidden)]
pub fn mcp_input_value(stored: &str) -> serde_json::Value {
    let answer = match PromptAnswers::decode_stored(stored) {
        StoredAnswer::Answers(answers) if answers.question_count() == 1 => {
            answers.into_answers().remove(0).answer
        }
        StoredAnswer::Answers(answers) => {
            return serde_json::to_value(answers.answers()).unwrap_or_default()
        }
        // WHY: An MCP-owned question resolves only through an answer.
        StoredAnswer::Closed(closure) => return serde_json::Value::String(closure.render()),
        StoredAnswer::Legacy(text) => text,
    };
    serde_json::from_str(&answer).unwrap_or(serde_json::Value::String(answer))
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn record_and_claim_answer_for_test(
    conn: &cairn_db::storage::TrackedConnection,
    prompt_id: &str,
    answers: &PromptAnswers,
    now_ms: i64,
) -> Result<Option<AnswerClaim>, DbError> {
    record_and_claim_answer_conn(conn, prompt_id, answers, now_ms).await
}

pub(crate) async fn record_and_claim_answer_conn(
    conn: &cairn_db::storage::TrackedConnection,
    prompt_id: &str,
    answers: &PromptAnswers,
    now_ms: i64,
) -> Result<Option<AnswerClaim>, DbError> {
    let mut rows = conn
        .query(
            "SELECT mcp_wait_id,response,mcp_consumed_at FROM prompts WHERE id=?1",
            params![prompt_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let Some(wait_id) = row.opt_text(0)? else {
        return Ok(None);
    };
    if row.opt_text(1)?.is_some() || row.opt_i64(2)?.is_some() {
        return Ok(Some(AnswerClaim::AlreadyConsumed { wait_id }));
    }
    let stored = answers.to_stored();
    let changed = conn
        .execute(
            "UPDATE prompts SET response=?2,answered_at=?3,mcp_consumed_at=?3 WHERE id=?1 AND response IS NULL AND withdrawn_at IS NULL AND mcp_consumed_at IS NULL",
            params![prompt_id, stored.as_str(), now_ms],
        )
        .await?;
    if changed == 0 {
        return Ok(Some(AnswerClaim::AlreadyConsumed { wait_id }));
    }
    // WHY: Prompt answers use milliseconds; entry resolutions use seconds.
    let _ = cairn_db::stored_status::notifications::question_closed(
        conn,
        prompt_id,
        now_ms.div_euclid(1000),
    )
    .await?;
    Ok(Some(AnswerClaim::Claimed {
        wait_id,
        answer: mcp_input_value(&stored),
    }))
}

#[doc(hidden)]
pub fn advance_mrtr(
    state: &mut McpContinuationState,
    request_state: Option<String>,
) -> Result<(), String> {
    if state.mrtr_round >= MAX_MRTR_ROUNDS {
        return Err(format!("MCP input exceeded {MAX_MRTR_ROUNDS} rounds"));
    }
    state.mrtr_round += 1;
    state.request_state = request_state;
    state.pending_prompt_id = None;
    Ok(())
}

pub fn set_task(
    state: &mut McpContinuationState,
    id: String,
    poll_interval_ms: u64,
    now_ms: i64,
    ttl_ms: Option<u64>,
) {
    let poll_interval_ms = poll_interval_ms.max(100);
    state.task = Some(McpTaskCoordinates {
        id,
        poll_interval_ms,
    });
    state.next_poll_at_ms =
        Some(now_ms.saturating_add(poll_interval_ms.min(i64::MAX as u64) as i64));
    let default_deadline = now_ms.saturating_add(DEFAULT_CONTINUATION_TTL_MS);
    let task_deadline = ttl_ms
        .map(|ttl| now_ms.saturating_add(ttl.min(i64::MAX as u64) as i64))
        .unwrap_or(default_deadline);
    state.deadline_ms = Some(
        state
            .deadline_ms
            .unwrap_or(default_deadline)
            .min(task_deadline),
    );
}

#[doc(hidden)]
pub fn ensure_deadline(state: &mut McpContinuationState, now_ms: i64) {
    state
        .deadline_ms
        .get_or_insert_with(|| now_ms.saturating_add(DEFAULT_CONTINUATION_TTL_MS));
}

#[doc(hidden)]
pub fn schedule_next_poll(state: &mut McpContinuationState, now_ms: i64) -> Result<i64, String> {
    let task = state
        .task
        .as_ref()
        .ok_or_else(|| "MCP continuation has no task".to_string())?;
    let next = now_ms.saturating_add(task.poll_interval_ms.min(i64::MAX as u64) as i64);
    if state.deadline_ms.is_some_and(|deadline| next > deadline) {
        return Err("MCP task deadline expired".to_string());
    }
    state.next_poll_at_ms = Some(next);
    Ok(next)
}

#[doc(hidden)]
pub fn clear_task(state: &mut McpContinuationState) {
    state.task = None;
    state.next_poll_at_ms = None;
}

#[doc(hidden)]
pub fn decode(json: &str) -> Result<McpContinuationState, String> {
    let PersistedCondition::McpContinuation { state } = serde_json::from_str(json)
        .map_err(|error| format!("malformed MCP continuation state: {error}"))?;
    validate(&state)?;
    Ok(state)
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum DriveOutcome {
    Pending,
    Terminal(String),
}

#[doc(hidden)]
pub async fn drive(
    orch: crate::orchestrator::Orchestrator,
    db: std::sync::Arc<LocalDb>,
    record: super::durable_suspend::Record,
) -> DriveOutcome {
    let lock = drive_lock(&record.id).await;
    let _guard = lock.lock().await;
    let (server_key, notes) = load(&db, &record.id)
        .await
        .ok()
        .flatten()
        .map(|state| (state.server, state.notes))
        .unwrap_or_default();
    match drive_inner(&orch, &db, &record).await {
        Ok(Some(result)) => {
            let text = render_completion(&orch, &record, &server_key, result).await;
            DriveOutcome::Terminal(
                serde_json::json!({"outcome":"completed","result":with_call_notes(text, &notes)})
                    .to_string(),
            )
        }
        Ok(None) => DriveOutcome::Pending,
        Err(error) => DriveOutcome::Terminal(
            serde_json::json!({"outcome":"error","error":with_call_notes(error, &notes)})
                .to_string(),
        ),
    }
}

async fn render_completion(
    orch: &crate::orchestrator::Orchestrator,
    record: &super::durable_suspend::Record,
    server_key: &str,
    result: crate::gateway::McpToolCallResult,
) -> String {
    let text = crate::gateway::append_link_affordance(
        result.text,
        &result.links,
        crate::config::secrets::server_of_credential_key(server_key),
    );
    let mut body = cairn_common::read::AnchoredText::new(text, result.images);
    cairn_core_base::durable_content::images::promote_images(
        &orch.db,
        &request_of(record),
        &mut body,
    )
    .await;
    body.into_parts().0
}

#[doc(hidden)]
pub fn completed_text(resolution: &str) -> Option<String> {
    #[derive(Deserialize)]
    struct Completion {
        outcome: String,
        result: String,
    }
    serde_json::from_str::<Completion>(resolution)
        .ok()
        .filter(|completion| completion.outcome == "completed")
        .map(|completion| completion.result)
}

fn request_of(record: &super::durable_suspend::Record) -> cairn_common::protocol::CallbackRequest {
    cairn_common::protocol::CallbackRequest {
        answer_bound_ms: None,
        cwd: ".".into(),
        run_id: Some(record.run_id.clone()),
        tool: "run".into(),
        payload: serde_json::Value::Null,
        tool_use_id: None,
        thread_id: None,
        origin: None,
        callback_id: None,
    }
}

#[doc(hidden)]
pub fn with_call_notes(text: String, notes: &[String]) -> String {
    cairn_common::adjustment::with_rendered(text, notes)
}

async fn drive_inner(
    orch: &crate::orchestrator::Orchestrator,
    db: &LocalDb,
    record: &super::durable_suspend::Record,
) -> Result<Option<crate::gateway::McpToolCallResult>, String> {
    use crate::gateway::McpTaskOutcome;
    let mut state = load(db, &record.id)
        .await?
        .ok_or("MCP continuation was lost")?;
    if let Some(result) = take_complete(&state) {
        return Ok(Some(result));
    }
    if let Some(operation) = state.pending_operation.clone() {
        dispatch_pending_operation(orch, db, &record.id, &mut state, operation).await?;
        return Ok(take_complete(&state));
    }
    if let Some(prompt_id) = state.pending_prompt_id.clone() {
        let Some(response) = load_answer(db, &prompt_id).await? else {
            if state
                .deadline_ms
                .is_some_and(|deadline| chrono::Utc::now().timestamp_millis() >= deadline)
            {
                return Err("MCP input expired".into());
            }
            return Ok(None);
        };
        state.pending_prompt_id = None;
        state.pending_input_requests = None;
        if state.task_input_pending {
            let task_id = state.task.as_ref().ok_or("MCP task was lost")?.id.clone();
            state.pending_operation = Some(PendingOperation::UpdateTask {
                operation_id: cairn_common::ids::mint_child(&record.id),
                task_id,
                input_responses: response,
            });
        } else {
            let request_state = state.request_state.clone();
            advance_mrtr(&mut state, request_state)?;
            state.pending_operation = Some(PendingOperation::ContinueTool {
                operation_id: cairn_common::ids::mint_child(&record.id),
                input_responses: response,
                request_state: state.request_state.clone(),
            });
        }
        store(db, &record.id, &state).await?;
        return Ok(None);
    }
    if let Some(requests) = state.pending_input_requests.clone() {
        let payload = input_prompt(requests);
        let request = request_of(record);
        let _ =
            crate::authorization::prompts::ask_mcp_questions(orch, &request, payload, &record.id)
                .await;
        let prompt_id = latest_prompt(db, &record.id)
            .await?
            .ok_or("MCP input prompt was not persisted")?;
        state.pending_prompt_id = Some(prompt_id);
        store(db, &record.id, &state).await?;
        return Ok(None);
    }
    let task = state
        .task
        .clone()
        .ok_or("MCP continuation has neither input nor task")?;
    let now = chrono::Utc::now().timestamp_millis();
    if state.deadline_ms.is_some_and(|deadline| now >= deadline) {
        return Err("MCP task TTL expired".into());
    }
    if state.next_poll_at_ms.is_some_and(|next| next > now) {
        return Ok(None);
    }
    match orch
        .mcp_gateway()
        .ok_or("MCP gateway is not available")?
        .get_task(
            &state.session_key,
            &state.server,
            &state.brokered("mcp task poll").await?,
            &task.id,
        )
        .await?
    {
        McpTaskOutcome::Working { poll_interval_ms } => {
            if let Some(ms) = poll_interval_ms {
                state.task.as_mut().unwrap().poll_interval_ms = ms.max(100);
            }
            schedule_next_poll(&mut state, chrono::Utc::now().timestamp_millis())?;
            store(db, &record.id, &state).await?;
            Ok(None)
        }
        McpTaskOutcome::InputRequired { input_requests } => {
            state.pending_input_requests = Some(input_requests);
            state.task_input_pending = true;
            store(db, &record.id, &state).await?;
            Ok(None)
        }
        McpTaskOutcome::Complete(result) => {
            state.arguments = serde_json::json!({"__cairn_complete": result});
            clear_task(&mut state);
            store(db, &record.id, &state).await?;
            Ok(take_complete(&state))
        }
        McpTaskOutcome::Failed { message } => Err(format!("MCP task failed: {message}")),
        McpTaskOutcome::Cancelled => Err("MCP task was cancelled".into()),
    }
}

pub(super) const SCHEDULER_SCAN_LIMIT: usize = 64;
// WHY: Delay the first scheduler transition so the provider can receive the suspended response.
#[doc(hidden)]
pub const INITIAL_PARK_HANDOFF_MS: i64 = 1_000;
pub(crate) const SCHEDULER_INTERVAL: std::time::Duration = std::time::Duration::from_millis(250);

#[doc(hidden)]
pub const LOAD_RECORD_SQL: &str = "SELECT id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,created_at FROM agent_waits WHERE id=?1 AND state='pending'";

async fn load_record(
    db: &LocalDb,
    wait_id: &str,
) -> Result<Option<super::durable_suspend::Record>, String> {
    let wait_id = wait_id.to_owned();
    db.read(|conn| {
        let wait_id = wait_id.clone();
        Box::pin(async move {
            let mut rows = conn.query(LOAD_RECORD_SQL, params![wait_id]).await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let condition = serde_json::from_str(&row.text(6)?)
                .map_err(|error| DbError::internal(error.to_string()))?;
            Ok(Some(super::durable_suspend::Record {
                id: row.text(0)?,
                job_id: row.text(1)?,
                run_id: row.text(2)?,
                session_id: row.text(3)?,
                turn_id: row.text(4)?,
                tool_use_id: row.text(5)?,
                condition,
                deadline: row.opt_i64(7)?,
                created: row.i64(8)?,
            }))
        })
    })
    .await
    .map_err(|error| error.to_string())
}

// WHY: The partial due index excludes resolved history and keeps condition JSON
// off the tick path. Probe only the currently awaited prompt to avoid
// rescheduling on answers the continuation already consumed.
#[doc(hidden)]
pub const DUE_SQL: &str = "SELECT id FROM agent_waits WHERE state='pending' AND kind='mcp_continuation' AND created_at<=?1-?2 AND (due_at_ms<=?1 OR (pending_prompt_id IS NOT NULL AND EXISTS (SELECT 1 FROM prompts WHERE prompts.id=agent_waits.pending_prompt_id AND prompts.mcp_wait_id=agent_waits.id AND prompts.response IS NOT NULL))) ORDER BY COALESCE(next_poll_at_ms,deadline_ms,created_at),created_at LIMIT ?3";

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub const REFERENCE_DUE_SQL: &str = "SELECT id FROM agent_waits WHERE state='pending' AND created_at<=?1-?2 AND json_extract(condition_json,'$.kind')='mcp_continuation' AND (deadline_ms<=?1 OR json_type(condition_json,'$.state.pending_operation') NOT IN ('null') OR (json_type(condition_json,'$.state.pending_input_requests') NOT IN ('null') AND json_type(condition_json,'$.state.pending_prompt_id') IN ('null')) OR EXISTS (SELECT 1 FROM prompts WHERE prompts.mcp_wait_id=agent_waits.id AND prompts.response IS NOT NULL) OR (json_type(condition_json,'$.state.task') NOT IN ('null') AND COALESCE(json_extract(condition_json,'$.state.next_poll_at_ms'),0)<=?1)) ORDER BY COALESCE(json_extract(condition_json,'$.state.next_poll_at_ms'),deadline_ms,created_at),created_at LIMIT ?3";

#[doc(hidden)]
pub async fn due_wait_ids(db: &LocalDb, now_ms: i64) -> Result<Vec<String>, String> {
    query_due(db, DUE_SQL, now_ms, SCHEDULER_SCAN_LIMIT).await
}

#[doc(hidden)]
pub async fn query_due(
    db: &LocalDb,
    sql: &'static str,
    now_ms: i64,
    limit: usize,
) -> Result<Vec<String>, String> {
    db.read(move |conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(sql, params![now_ms, INITIAL_PARK_HANDOFF_MS, limit as i64])
                .await?;
            let mut ids = Vec::new();
            while let Some(row) = rows.next().await? {
                ids.push(row.text(0)?);
            }
            Ok(ids)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn drive_and_resolve(
    orch: crate::orchestrator::Orchestrator,
    db: Arc<LocalDb>,
    wait_id: String,
) {
    let Ok(Some(record)) = load_record(&db, &wait_id).await else {
        return;
    };
    if let DriveOutcome::Terminal(result) = drive(orch.clone(), db.clone(), record.clone()).await {
        super::durable_suspend::drive_resolution(&orch, &db, &record, &result, false).await;
    }
}

// WHY: Only the scheduler drives the wait. Durable triggers remain visible
// after restart, including answers committed while the driver was down.
fn arm(orch: crate::orchestrator::Orchestrator, db: Arc<LocalDb>, wait_id: String) {
    cairn_common::task::spawn(drive_and_resolve(orch, db, wait_id));
}

#[doc(hidden)]
pub async fn scheduler_tick(orch: &crate::orchestrator::Orchestrator) {
    for db in orch.db.all_dbs().await {
        match due_wait_ids(&db, chrono::Utc::now().timestamp_millis()).await {
            Ok(ids) => {
                for wait_id in ids {
                    arm(orch.clone(), db.clone(), wait_id);
                }
            }
            Err(error) => log::warn!("durable MCP scheduler scan failed: {error}"),
        }
    }
}

fn input_prompt(requests: serde_json::Value) -> crate::callback::types::AskUserPayload {
    crate::callback::types::AskUserPayload {
        questions: vec![crate::callback::types::Question {
            question: format!("The MCP tool requires input: {requests}"),
            header: Some("MCP input".into()),
            options: vec![crate::callback::types::QuestionOption {
                label: "Continue".into(),
                description: "Submit this response to the MCP tool".into(),
                recommended: false,
            }],
            multi_select: false,
            action: None,
        }],
    }
}

async fn latest_prompt(db: &LocalDb, wait_id: &str) -> Result<Option<String>, String> {
    let wait_id = wait_id.to_string();
    db.read(|conn| {
        let wait_id = wait_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id FROM prompts WHERE mcp_wait_id=?1 ORDER BY created_at DESC LIMIT 1",
                    params![wait_id],
                )
                .await?;
            rows.next().await?.map(|row| row.text(0)).transpose()
        })
    })
    .await
    .map_err(|e| e.to_string())
}

async fn load_answer(db: &LocalDb, prompt_id: &str) -> Result<Option<serde_json::Value>, String> {
    let id = prompt_id.to_string();
    let stored = db
        .read(|conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT response FROM prompts WHERE id=?1", params![id])
                    .await?;
                Ok(rows
                    .next()
                    .await?
                    .and_then(|row| row.opt_text(0).ok().flatten()))
            })
        })
        .await
        .map_err(|e| e.to_string())?;
    Ok(stored.map(|answer| mcp_input_value(&answer)))
}

fn apply_call_outcome(
    db: &LocalDb,
    wait_id: &str,
    state: &mut McpContinuationState,
    outcome: McpCallOutcome,
) -> Result<(), String> {
    let _ = (db, wait_id);
    match outcome {
        McpCallOutcome::Complete(result) => {
            state.arguments = serde_json::json!({"__cairn_complete": result});
            clear_task(state);
        }
        McpCallOutcome::InputRequired {
            input_requests,
            request_state,
        } => {
            state.pending_input_requests = Some(input_requests);
            state.request_state = request_state;
        }
        McpCallOutcome::Task {
            task_id,
            poll_interval_ms,
            ttl_ms,
        } => {
            set_task(
                state,
                task_id,
                poll_interval_ms.unwrap_or(500),
                chrono::Utc::now().timestamp_millis(),
                ttl_ms,
            );
        }
    }
    Ok(())
}

fn take_complete(state: &McpContinuationState) -> Option<crate::gateway::McpToolCallResult> {
    serde_json::from_value(state.arguments.get("__cairn_complete")?.clone()).ok()
}

fn validate(state: &McpContinuationState) -> Result<(), String> {
    for (name, value) in [
        ("server", state.server.as_str()),
        ("session key", state.session_key.as_str()),
        ("tool", state.tool.as_str()),
    ] {
        if value.trim().is_empty() {
            return Err(format!("MCP continuation {name} is empty"));
        }
    }
    if state.mrtr_round > MAX_MRTR_ROUNDS {
        return Err(format!("MCP continuation round exceeds {MAX_MRTR_ROUNDS}"));
    }
    if state.task.is_none() && state.next_poll_at_ms.is_some() {
        return Err("MCP continuation has a poll time without a task".to_string());
    }
    Ok(())
}
