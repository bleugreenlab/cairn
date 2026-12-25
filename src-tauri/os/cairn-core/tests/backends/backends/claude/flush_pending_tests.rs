use cairn_core::internal::agent_process::process::{RunHandle, RunOccupancy};
use cairn_core::internal::agent_process::stream::{ToolUseInfo, TranscriptEvent};
use cairn_core::internal::backends::claude::{claude_runtime, ClaudeBackend};
use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core::transcripts::stream_store::open_stream;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
use cairn_db::turso::params;
use cairn_session::backends::claude::{merge_pending_assistant, StreamingState};
use std::sync::Arc;

async fn test_db() -> LocalDb {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("flush-pending-test.db"))
        .await
        .unwrap();
    db
}

fn build_orch(db: LocalDb) -> Orchestrator {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
    let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
    let services = Arc::new(TestServicesBuilder::new().build());
    let orch = OrchestratorBuilder::new(
        db_state,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    orch.turn_end_tails.set_inline(true);
    orch
}

async fn insert_run(orch: &Orchestrator, id: &str) {
    let now = chrono::Utc::now().timestamp() as i32;
    orch.db
        .local
        .write(|conn| {
            let id = id.to_string();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO runs(
                             id, status, session_id, created_at, updated_at
                         )
                         VALUES (?1, 'live', 'session-1', ?2, ?3)",
                    params![id.as_str(), now, now],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}

async fn insert_turn(orch: &Orchestrator, run_id: &str, turn_id: &str) {
    let now = chrono::Utc::now().timestamp() as i32;
    orch.db
        .local
        .write(|conn| {
            let run_id = run_id.to_string();
            let turn_id = turn_id.to_string();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO turns(
                             id, session_id, run_id, sequence, state, start_reason,
                             created_at, updated_at
                         )
                         VALUES (?1, 'session-1', ?2, 1, 'running', 'initial', ?3, ?4)",
                    params![turn_id.as_str(), run_id.as_str(), now, now],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}

fn write_tool_assistant(tool_use_id: &str) -> TranscriptEvent {
    TranscriptEvent {
        event_type: "assistant".to_string(),
        session_id: Some("session-1".to_string()),
        parent_tool_use_id: None,
        content: None,
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: Some(vec![ToolUseInfo {
            id: tool_use_id.to_string(),
            name: "mcp__cairn__write".to_string(),
            input: serde_json::json!({ "changes": [] }),
        }]),
        tool_use_id: None,
        tool_result: None,
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw: None,
    }
}

fn read_tool_assistant(tool_use_id: &str) -> TranscriptEvent {
    TranscriptEvent {
        event_type: "assistant".to_string(),
        session_id: Some("session-1".to_string()),
        parent_tool_use_id: None,
        content: None,
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: Some(vec![ToolUseInfo {
            id: tool_use_id.to_string(),
            name: "mcp__cairn__read".to_string(),
            input: serde_json::json!({ "paths": [] }),
        }]),
        tool_use_id: None,
        tool_result: None,
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw: None,
    }
}

async fn count_events(orch: &Orchestrator, run_id: &str) -> i64 {
    let sql = format!("SELECT COUNT(*) FROM events WHERE run_id = '{run_id}'");
    orch.db
        .local
        .query_one(sql.as_str(), (), |row| row.i64(0))
        .await
        .unwrap()
}

async fn count_assistant_with_tooluse(orch: &Orchestrator, run_id: &str, tool_use_id: &str) -> i64 {
    let sql = format!(
        "SELECT COUNT(*) FROM events \
             WHERE run_id = '{run_id}' AND event_type = 'assistant' \
             AND data LIKE '%{tool_use_id}%'"
    );
    orch.db
        .local
        .query_one(sql.as_str(), (), |row| row.i64(0))
        .await
        .unwrap()
}

async fn sequences(orch: &Orchestrator, run_id: &str) -> Vec<i64> {
    let sql =
        format!("SELECT sequence FROM events WHERE run_id = '{run_id}' ORDER BY sequence ASC");
    orch.db
        .local
        .query_all(sql, (), |row| row.i64(0))
        .await
        .unwrap()
}

// WHY: A tool result can arrive after a consolidated assistant event but before the closing delta;
// exercise that interleaving with the stream's sequence slot still reserved.
fn streamed_tool_turn_fixture() -> String {
    [
            r#"{"type":"system","subtype":"init","session_id":"session-1","cwd":"/tmp","model":"claude-opus-4","tools":["mcp__cairn__read","mcp__cairn__search","mcp__cairn__write","mcp__cairn__run"],"mcp_servers":[{"name":"cairn","status":"connected"}]}"#,
            r#"{"type":"stream_event","session_id":"session-1","event":{"type":"message_start","message":{"id":"msg_01","role":"assistant","model":"claude-opus-4"}}}"#,
            r#"{"type":"stream_event","session_id":"session-1","event":{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}}"#,
            r#"{"type":"stream_event","session_id":"session-1","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Reading the file."}}}"#,
            r#"{"type":"stream_event","session_id":"session-1","event":{"type":"content_block_stop","index":0}}"#,
            r#"{"type":"stream_event","session_id":"session-1","event":{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"toolu_01","name":"mcp__cairn__read","input":{}}}}"#,
            r#"{"type":"stream_event","session_id":"session-1","event":{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"paths\":[\"file:src/lib.rs\"]}"}}}"#,
            r#"{"type":"stream_event","session_id":"session-1","event":{"type":"content_block_stop","index":1}}"#,
            r#"{"type":"assistant","uuid":"evt-assistant","session_id":"session-1","message":{"role":"assistant","content":[{"type":"text","text":"Reading the file."},{"type":"tool_use","id":"toolu_01","name":"mcp__cairn__read","input":{"paths":["file:src/lib.rs"]}}]}}"#,
            r#"{"type":"user","uuid":"evt-tool-result","session_id":"session-1","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_01","content":"pub fn main() {}"}]}}"#,
            r#"{"type":"stream_event","session_id":"session-1","event":{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"input_tokens":11,"output_tokens":22,"cache_read_input_tokens":0,"cache_creation_input_tokens":0}}}"#,
            r#"{"type":"stream_event","session_id":"session-1","event":{"type":"message_stop"}}"#,
            r#"{"type":"result","subtype":"success","session_id":"session-1","is_error":false,"duration_ms":1200,"num_turns":1,"total_cost_usd":0.01,"usage":{"input_tokens":11,"output_tokens":22,"cache_read_input_tokens":0,"cache_creation_input_tokens":0}}"#,
        ]
        .join("\n")
}

#[tokio::test]
async fn resumed_reader_persists_tool_result_while_serving_successor() {
    let orch = build_orch(test_db().await);
    insert_run(&orch, "run-reader").await;
    insert_turn(&orch, "run-reader", "successor-turn").await;
    orch.process_state
        .register_process(
            "run-reader".to_string(),
            RunHandle::test_handle(Some("session-1"), None),
        )
        .unwrap();
    assert_eq!(
        orch.process_state.get_occupancy("run-reader"),
        Some(RunOccupancy::Idle)
    );
    orch.process_state.transition_to_active("run-reader");
    orch.process_state
        .begin_turn("run-reader", "successor-turn");
    assert_eq!(
        orch.process_state.get_occupancy("run-reader"),
        Some(RunOccupancy::ServingTurn("successor-turn".to_string()))
    );

    let orch_thread = orch.clone();
    let run_db = orch.db.local.clone();
    let emitter = orch.services.emitter.clone();
    let stdout = Box::new(std::io::Cursor::new(
        streamed_tool_turn_fixture().into_bytes(),
    ));
    std::thread::spawn(move || {
        ClaudeBackend::reader_thread(
            &orch_thread,
            &emitter,
            "run-reader",
            Some("session-1".to_string()),
            None,
            false,
            false,
            stdout,
            None,
            run_db,
        );
    })
    .join()
    .unwrap();

    let sequences = sequences(&orch, "run-reader").await;
    assert_eq!(
        sequences,
        (0..sequences.len() as i64).collect::<Vec<_>>(),
        "sequences must be exactly 0..n — no duplicate, no gap"
    );

    let types = orch
        .db
        .local
        .query_all(
            "SELECT event_type FROM events WHERE run_id = 'run-reader' ORDER BY sequence ASC",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        types,
        vec![
            "system:init".to_string(),
            "assistant".to_string(),
            "tool_result".to_string(),
            "result:success".to_string(),
        ],
        "the assistant message sorts where it STARTED streaming, ahead of the \
             tool_result that arrived before its trailing message_delta"
    );
    let terminal_turn = orch
        .db
        .local
        .query_opt(
            "SELECT turn_id FROM events WHERE run_id='run-reader' AND event_type='result:success'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        terminal_turn, "successor-turn",
        "persist the Result before the host clears the current turn"
    );
}

const STATED_INTENT: &str = "Reading both files first.";
const TURN_REASONING_TOKENS: u32 = 412;

// WHY: Use synthetic signatures; never commit a provider reasoning signature.
fn reasoning_turn_fixture(visible: Option<&str>) -> String {
    use serde_json::{json, Value};
    let sid = "session-1";
    let stream = |event: Value| json!({"type": "stream_event", "session_id": sid, "event": event});
    let assistant = |uuid: &str, content: Value| {
        json!({"type": "assistant", "uuid": uuid, "session_id": sid,
                   "message": {"role": "assistant", "content": content}})
    };
    let estimate = |tokens: u32| json!({"type": "system", "subtype": "thinking_tokens", "session_id": sid, "estimated_tokens": tokens});
    let signature = |index: usize| {
        stream(json!({"type": "content_block_delta", "index": index,
                          "delta": {"type": "signature_delta", "signature": "<redacted>"}}))
    };
    let mut lines = vec![
        json!({"type": "system", "subtype": "init", "session_id": sid, "cwd": "/tmp",
                   "model": "claude-fable-5",
                   "tools": cairn_session::agent_process::toolkits::CORE_VERBS,
                   "mcp_servers": [{"name": "cairn", "status": "connected"}]}),
        stream(json!({"type": "message_start",
                          "message": {"id": "msg_01", "role": "assistant", "model": "claude-fable-5"}})),
        stream(json!({"type": "content_block_start", "index": 0,
                          "content_block": {"type": "thinking", "thinking": ""}})),
        estimate(120),
        signature(0),
        stream(json!({"type": "content_block_stop", "index": 0})),
        assistant(
            "evt-private",
            json!([{"type": "thinking", "thinking": "", "signature": "<redacted>"}]),
        ),
    ];
    let mut tool_index = 1;
    if let Some(prose) = visible {
        let (head, tail) = prose.split_at(prose.len() / 2);
        lines.extend([
            stream(json!({"type": "content_block_start", "index": 1,
                              "content_block": {"type": "thinking", "thinking": ""}})),
            stream(json!({"type": "content_block_delta", "index": 1,
                              "delta": {"type": "thinking_delta", "thinking": head}})),
            estimate(380),
            stream(json!({"type": "content_block_delta", "index": 1,
                              "delta": {"type": "thinking_delta", "thinking": tail}})),
            signature(1),
            stream(json!({"type": "content_block_stop", "index": 1})),
            assistant(
                "evt-visible",
                json!([{"type": "thinking", "thinking": prose, "signature": "<redacted>"}]),
            ),
        ]);
        tool_index = 2;
    }
    lines.extend([
            stream(json!({"type": "content_block_start", "index": tool_index,
                          "content_block": {"type": "tool_use", "id": "toolu_01", "name": "mcp__cairn__read", "input": {}}})),
            stream(json!({"type": "content_block_delta", "index": tool_index,
                          "delta": {"type": "input_json_delta", "partial_json": "{\"paths\":[\"file:notes.txt\"]}"}})),
            stream(json!({"type": "content_block_stop", "index": tool_index})),
            assistant("evt-tool", json!([{"type": "tool_use", "id": "toolu_01", "name": "mcp__cairn__read",
                                          "input": {"paths": ["file:notes.txt"]}}])),
            stream(json!({"type": "message_delta", "delta": {"stop_reason": "tool_use"},
                          "usage": {"input_tokens": 11, "output_tokens": 470,
                                    "output_tokens_details": {"thinking_tokens": TURN_REASONING_TOKENS}}})),
            stream(json!({"type": "message_stop"})),
            json!({"type": "user", "uuid": "evt-tool-result", "session_id": sid,
                   "message": {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "toolu_01", "content": "three lines"}]}}),
            json!({"type": "result", "subtype": "success", "session_id": sid, "is_error": false,
                   "duration_ms": 1200, "num_turns": 1, "total_cost_usd": 0.01,
                   "usage": {"input_tokens": 11, "output_tokens": 470}}),
        ]);
    lines
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n")
}

async fn replay_reasoning_turn(orch: &Orchestrator, run_id: &str, fixture: String) {
    insert_run(orch, run_id).await;
    insert_turn(orch, run_id, "turn-1").await;
    orch.process_state
        .register_process(
            run_id.to_string(),
            RunHandle::test_handle(Some("session-1"), None),
        )
        .unwrap();
    orch.process_state.transition_to_active(run_id);
    orch.process_state.begin_turn(run_id, "turn-1");
    let orch_thread = orch.clone();
    let run_db = orch.db.local.clone();
    let emitter = orch.services.emitter.clone();
    let run_id_thread = run_id.to_string();
    std::thread::spawn(move || {
        ClaudeBackend::reader_thread(
            &orch_thread,
            &emitter,
            &run_id_thread,
            Some("session-1".to_string()),
            None,
            false,
            false,
            Box::new(std::io::Cursor::new(fixture.into_bytes())),
            None,
            run_db,
        );
    })
    .join()
    .unwrap();
}

async fn persisted_reasoning(
    orch: &Orchestrator,
    run_id: &str,
) -> (Vec<String>, Vec<String>, Vec<i64>) {
    let db = &orch.db.local;
    let types = db
        .query_all(
            format!("SELECT event_type FROM events WHERE run_id = '{run_id}' ORDER BY sequence"),
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    let prose = db
        .query_all(
            format!(
                "SELECT COALESCE(json_extract(data, '$.thinking'), '<none>') FROM events \
                     WHERE run_id = '{run_id}' AND event_type = 'assistant' ORDER BY sequence"
            ),
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    let counts = db
        .query_all(
            format!(
                "SELECT COALESCE(thinking_tokens, -1) FROM events \
                     WHERE run_id = '{run_id}' AND event_type = 'assistant' ORDER BY sequence"
            ),
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    (types, prose, counts)
}

async fn persisted_errors(orch: &Orchestrator, run_id: &str) -> Vec<String> {
    orch.db
        .local
        .query_all(
            format!(
                "SELECT data FROM events \
                     WHERE run_id = '{run_id}' AND event_type = 'system:error' ORDER BY sequence"
            ),
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn a_private_then_visible_reasoning_turn_persists_prose_and_count() {
    let orch = build_orch(test_db().await);
    replay_reasoning_turn(
        &orch,
        "run-fable",
        reasoning_turn_fixture(Some(STATED_INTENT)),
    )
    .await;
    let (types, prose, counts) = persisted_reasoning(&orch, "run-fable").await;
    assert_eq!(
        types,
        ["system:init", "assistant", "tool_result", "result:success"],
        "one assistant event for the turn: no orphan row for either reasoning block; \
             errors: {:?}",
        persisted_errors(&orch, "run-fable").await
    );
    assert_eq!(
        prose,
        [STATED_INTENT],
        "the stated intent, with no leading separator"
    );
    assert_eq!(counts, [TURN_REASONING_TOKENS as i64]);
}

#[tokio::test]
async fn a_private_only_reasoning_turn_persists_the_count_and_no_prose() {
    let orch = build_orch(test_db().await);
    replay_reasoning_turn(&orch, "run-opus", reasoning_turn_fixture(None)).await;
    let (types, prose, counts) = persisted_reasoning(&orch, "run-opus").await;
    assert_eq!(
        types,
        ["system:init", "assistant", "tool_result", "result:success"],
        "errors: {:?}",
        persisted_errors(&orch, "run-opus").await
    );
    assert_eq!(prose, ["<none>"]);
    assert_eq!(counts, [TURN_REASONING_TOKENS as i64]);
}

#[tokio::test]
async fn flush_commits_pending_assistant_paired_with_stream() {
    let orch = build_orch(test_db().await);
    insert_run(&orch, "run-paired").await;
    let opened = open_stream(
        orch.db.local.clone(),
        "run-paired",
        Some("session-1"),
        None,
        "claude",
    )
    .unwrap();
    let mut streaming_state = Some(StreamingState::new(&opened));
    let mut pending = Some(write_tool_assistant("toolu_paired"));

    flush_pending_assistant_before_suppress(
        &orch,
        &orch.db.local,
        "run-paired",
        Some("session-1"),
        &mut streaming_state,
        &mut pending,
        None,
    );

    assert!(pending.is_none(), "pending must be cleared after commit");
    assert!(
        streaming_state.is_none(),
        "stream must be consumed by finalize"
    );
    assert_eq!(
        count_assistant_with_tooluse(&orch, "run-paired", "toolu_paired").await,
        1,
        "the tool-call assistant event must be persisted"
    );
}

#[tokio::test]
async fn flush_inserts_directly_when_stream_already_gone() {
    let orch = build_orch(test_db().await);
    insert_run(&orch, "run-orphan").await;
    let mut streaming_state: Option<StreamingState> = None;
    let mut pending = Some(write_tool_assistant("toolu_orphan"));

    flush_pending_assistant_before_suppress(
        &orch,
        &orch.db.local,
        "run-orphan",
        Some("session-1"),
        &mut streaming_state,
        &mut pending,
        None,
    );

    assert!(pending.is_none(), "pending must be cleared after insert");
    assert_eq!(
        count_assistant_with_tooluse(&orch, "run-orphan", "toolu_orphan").await,
        1,
        "the tool-call assistant event must be persisted via direct insert"
    );
}

#[tokio::test]
async fn flush_is_noop_without_pending_assistant() {
    let orch = build_orch(test_db().await);
    insert_run(&orch, "run-empty").await;
    let mut streaming_state: Option<StreamingState> = None;
    let mut pending: Option<TranscriptEvent> = None;

    flush_pending_assistant_before_suppress(
        &orch,
        &orch.db.local,
        "run-empty",
        Some("session-1"),
        &mut streaming_state,
        &mut pending,
        None,
    );

    assert_eq!(
        count_events(&orch, "run-empty").await,
        0,
        "no pending message means nothing is written"
    );
}

#[test]
fn merge_appends_disjoint_tool_uses() {
    let mut parked = read_tool_assistant("toolu_read");
    let incoming = write_tool_assistant("toolu_write");
    merge_pending_assistant(&mut parked, &incoming);
    parked.tool_uses.as_ref().unwrap();
    assert!(
        parked.tool_name.is_none(),
        "multi-tool event must clear the legacy single-tool name"
    );
}

#[test]
fn merge_dedups_cumulative_tool_uses() {
    let mut parked = read_tool_assistant("toolu_read");
    let mut incoming = read_tool_assistant("toolu_read");
    incoming.tool_uses = Some(vec![
        ToolUseInfo {
            id: "toolu_read".to_string(),
            name: "mcp__cairn__read".to_string(),
            input: serde_json::json!({ "paths": [] }),
        },
        ToolUseInfo {
            id: "toolu_write".to_string(),
            name: "mcp__cairn__write".to_string(),
            input: serde_json::json!({ "changes": [] }),
        },
    ]);
    merge_pending_assistant(&mut parked, &incoming);
    let uses = parked.tool_uses.as_ref().unwrap();
    assert_eq!(uses.len(), 2, "duplicate read must not be re-added");
    assert_eq!(uses[0].id, "toolu_read");
    assert_eq!(uses[1].id, "toolu_write");
}

#[test]
fn merge_retains_parked_content_when_incoming_empty() {
    let mut parked = read_tool_assistant("toolu_read");
    parked.content = Some("I'll dig".to_string());
    let incoming = write_tool_assistant("toolu_write");
    merge_pending_assistant(&mut parked, &incoming);
    assert_eq!(parked.content.as_deref(), Some("I'll dig"));
}

#[test]
fn merge_adopts_incoming_prose_over_an_empty_parked_thinking() {
    let mut parked = read_tool_assistant("toolu_read");
    parked.thinking = Some(String::new());
    let mut incoming = write_tool_assistant("toolu_write");
    incoming.thinking = Some("Checking the second file too.".to_string());
    merge_pending_assistant(&mut parked, &incoming);
    assert_eq!(
        parked.thinking.as_deref(),
        Some("Checking the second file too."),
        "an empty parked thinking value is absence, not prose to protect"
    );
}

#[test]
fn merge_retains_parked_prose_against_a_later_message_without_any() {
    let mut parked = read_tool_assistant("toolu_read");
    parked.thinking = Some("Reading both files first.".to_string());
    let mut incoming = write_tool_assistant("toolu_write");
    incoming.thinking = None;
    merge_pending_assistant(&mut parked, &incoming);
    assert_eq!(
        parked.thinking.as_deref(),
        Some("Reading both files first.")
    );
}

#[test]
fn merge_keeps_single_tool_legacy_fields() {
    let mut parked = read_tool_assistant("toolu_read");
    let incoming = read_tool_assistant("toolu_read");
    merge_pending_assistant(&mut parked, &incoming);
    parked.tool_uses.as_ref().unwrap();
    assert_eq!(
        parked.tool_name.as_deref(),
        Some("mcp__cairn__read"),
        "a sole surviving tool repopulates the legacy single-tool name"
    );
}

#[tokio::test]
async fn merge_then_flush_persists_all_batched_tool_calls() {
    let orch = build_orch(test_db().await);
    insert_run(&orch, "run-merge").await;
    let opened = open_stream(
        orch.db.local.clone(),
        "run-merge",
        Some("session-1"),
        None,
        "claude",
    )
    .unwrap();
    let mut streaming_state = Some(StreamingState::new(&opened));

    let mut pending = Some(read_tool_assistant("toolu_read"));
    let write_event = write_tool_assistant("toolu_write");
    match pending.as_mut() {
        Some(parked) => merge_pending_assistant(parked, &write_event),
        None => pending = Some(write_event.clone()),
    }

    flush_pending_assistant_before_suppress(
        &orch,
        &orch.db.local,
        "run-merge",
        Some("session-1"),
        &mut streaming_state,
        &mut pending,
        None,
    );

    assert_eq!(
        count_assistant_with_tooluse(&orch, "run-merge", "toolu_read").await,
        1,
        "the read tool call must survive the batched turn"
    );
    assert_eq!(
        count_assistant_with_tooluse(&orch, "run-merge", "toolu_write").await,
        1,
        "the write tool call must survive the batched turn"
    );
}

fn flush_pending_assistant_before_suppress(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    run_id: &str,
    session_id: Option<&str>,
    state: &mut Option<StreamingState>,
    pending: &mut Option<TranscriptEvent>,
    usage: Option<&cairn_models::wire::claude_stream::Usage>,
) {
    let runtime = claude_runtime(
        orch,
        &orch.services.emitter,
        run_id,
        session_id.map(str::to_string),
        db.clone(),
    );
    cairn_session::backends::claude::flush_pending_assistant_before_suppress(
        &runtime, db, run_id, session_id, state, pending, usage,
    );
}
