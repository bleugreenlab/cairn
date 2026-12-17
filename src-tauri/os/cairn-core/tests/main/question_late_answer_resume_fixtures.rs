//! Fixtures `question_late_answer_resume` shares between cairn-core's and cairn-resources' test
//! binaries; each compiles this file, using what its own tests need.

#![allow(dead_code, unused_imports)]

use crate::common;
use cairn_common::identity::AppearanceTransport;
use cairn_core::internal::authorization::permission::record_permission_response;
use cairn_core::internal::authorization::prompts::{answer_prompt_id, PromptAnswerOutcome};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::host_wait_successor::{HostWaitContinuation, HostWaitSuccessor};
use cairn_core::internal::storage::{LocalDb, RowExt};
use cairn_core::messages::delivery::nudge_job_for_urgency;
use cairn_core::messages::queued::Delivery;
use cairn_core::models::question::{PromptAnswers, QuestionAnswer};
use cairn_core::turns::queries::ResolutionProvenance;
use cairn_db::turso::params;
use std::sync::{Arc, Mutex};

/// How the asking turn stands when the answer arrives.
pub struct Asked {
    /// The asking turn's state: `yielded` for a blocking ask that outlived its
    /// inline budget, `running` for a non-blocking ask whose turn carried on.
    pub turn_state: &'static str,
    /// The originating `write` call, set only for a blocking ask.
    pub tool_use_id: Option<&'static str>,
    /// Whether the ask was non-blocking.
    pub background: bool,
}

pub const BACKGROUND_MID_TURN: Asked = Asked {
    turn_state: "running",
    tool_use_id: None,
    background: true,
};

/// A job with an open session, its asking turn, and one pending question
/// `prompt-1` (`q-1`) raised by that turn.
pub async fn seed_question(db: &LocalDb, asked: &Asked) {
    let project_id = common::create_project(db, "lateq").await;
    for sql in [
        "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
         VALUES ('issue-1', ?1, 1, 'late question', 'active', 1, 1)",
        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
         VALUES ('exec-1', 'recipe-default', 'issue-1', ?1, 'running', 1, 1)",
        "INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, uri_segment,
                           status, created_at, updated_at)
         VALUES ('job-1', 'exec-1', 'issue-1', ?1, 'Builder', 'builder', 'running', 1, 1)",
        "INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at, start_mode)
         VALUES ('run-1', 'issue-1', ?1, 'job-1', 'live', 1, 1, 'resume')",
    ] {
        db.execute(sql, params![project_id.as_str()]).await.unwrap();
    }
    let yield_reason = (asked.turn_state == "yielded").then_some("user_input");
    for sql in [
        "INSERT INTO sessions (id, job_id, status, backend_id, created_at, updated_at)
         VALUES ('session-1', 'job-1', 'open', 'handle-1', 1, 1)",
        "UPDATE runs SET session_id = 'session-1' WHERE id = 'run-1'",
    ] {
        db.execute(sql, ()).await.unwrap();
    }
    db.execute(
        "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, yield_reason,
                            start_reason, created_at, updated_at)
         VALUES ('turn-ask', 'session-1', 'run-1', 'job-1', 1, ?1, ?2, 'user_message', 1, 1)",
        params![asked.turn_state, yield_reason],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET current_session_id = 'session-1', current_turn_id = 'turn-ask'
         WHERE id = 'job-1'",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO prompts (id, run_id, job_id, questions, created_at, turn_id, uri_segment,
                              tool_use_id, background)
         VALUES ('prompt-1', 'run-1', 'job-1',
                 '[{\"question\":\"Which approach?\",\"options\":[]}]', 1, 'turn-ask', 'q-1', ?1, ?2)",
        params![asked.tool_use_id, i64::from(asked.background)],
    )
    .await
    .unwrap();
}

pub fn answer(text: &str) -> PromptAnswers {
    PromptAnswers::new(
        1,
        vec![QuestionAnswer {
            index: 0,
            answer: text.to_string(),
            selections: Vec::new(),
        }],
    )
    .unwrap()
}

pub fn provenance() -> ResolutionProvenance {
    ResolutionProvenance {
        id: "answer-resolution".to_string(),
        surface: AppearanceTransport::ResourcePatch,
        provider: None,
        conversation: None,
        actor: Some("cairn://p/lateq/1/1/builder".to_string()),
    }
}

pub async fn answer_q1(orch: &Orchestrator, text: &str) -> Result<PromptAnswerOutcome, String> {
    answer_prompt_id(orch, "prompt-1", answer(text), provenance()).await
}

pub async fn count(db: &LocalDb, sql: &'static str) -> i64 {
    db.query_one(sql, (), |row| row.i64(0)).await.unwrap()
}

/// A tool call as the asking agent's model makes it, reading `paths`. A tool no
/// handler answers, when `paths` is empty: the test then measures delivery alone.
pub fn model_call(run_id: Option<&str>, paths: &[&str]) -> McpCallbackRequest {
    let tool = if paths.is_empty() {
        "bogus_tool"
    } else {
        "read_batch"
    };
    let mut payload = serde_json::json!({ "paths": paths });
    cairn_common::protocol::stamp_callback_origin(
        &mut payload,
        cairn_common::protocol::MODEL_FACING_ORIGIN,
    );
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: run_id.map(str::to_string),
        tool: tool.to_string(),
        payload,
        tool_use_id: None,
        origin: None,
    }
}

/// How many of this tool boundary's reminders carry q-1's answer.
pub async fn answers_at_boundary(orch: &Orchestrator) -> usize {
    let output = orch
        .callbacks()
        .dispatch_tool(orch, &model_call(Some("run-1"), &[]))
        .await
        .into_inner();
    output
        .reminders
        .iter()
        .filter(|reminder| is_framed_answer(reminder))
        .count()
}

/// The answer as the asker reads it: the question's URI and first line, then
/// the answer.
pub fn is_framed_answer(text: &str) -> bool {
    text.contains("answered your question cairn://")
        && text.contains("/questions/q-1 (")
        && text.contains("):")
}

pub async fn pending_answer_rows(db: &LocalDb) -> i64 {
    count(
        db,
        "SELECT COUNT(*) FROM queued_messages
         WHERE id = 'prompt-1' AND delivery = 'steer' AND delivered_at IS NULL",
    )
    .await
}

/// A non-blocking ask whose turn has since yielded: a background ask never
/// yields, so another wait holds it.
pub const BACKGROUND_HELD: Asked = Asked {
    turn_state: "yielded",
    tool_use_id: None,
    background: true,
};

/// The orchestrator over a seeded database, with the job's warm process
/// parked: the asking call outlived its inline budget and durably suspended.
pub fn late_answer_host(
    temp: &tempfile::TempDir,
    db: Arc<LocalDb>,
) -> (Orchestrator, Arc<Mutex<Vec<u8>>>) {
    let orch = common::orchestrator(temp, db);
    let delivered = common::register_recording_process(&orch, "run-1", "session-1");
    orch.process_state.transition_to_warm("run-1");
    (orch, delivered)
}

pub fn delivered_text(delivered: &Arc<Mutex<Vec<u8>>>) -> String {
    String::from_utf8_lossy(&delivered.lock().unwrap()).into_owned()
}

/// `(id, state, run_id, end_reason)` of every `prompt_response` turn.
pub async fn prompt_response_turns(
    db: &LocalDb,
) -> Vec<(String, String, Option<String>, Option<String>)> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, state, run_id, end_reason FROM turns
                     WHERE start_reason = 'prompt_response' ORDER BY sequence",
                    (),
                )
                .await?;
            let mut turns = Vec::new();
            while let Some(row) = rows.next().await? {
                turns.push((
                    row.text(0)?,
                    row.text(1)?,
                    row.opt_text(2)?,
                    row.opt_text(3)?,
                ));
            }
            Ok(turns)
        })
    })
    .await
    .unwrap()
}
