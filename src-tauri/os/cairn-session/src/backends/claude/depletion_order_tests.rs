use super::runtime::{ClaudeEof, ClaudeHost, ClaudeRuntime, NativeCompaction, ProviderLimitReport};
use super::turn_result::{dispatch_claude_result, ClaudeResultContext};
use crate::agent_process::completion::{ClaudeTurnContext, ClaudeTurnOutcome};
use crate::agent_process::process::AgentProcessState;
use crate::agent_process::stream::{TokenCounts, TranscriptEvent};
use crate::transcripts::stream_store::EventInsert;
use crate::transcripts::stream_store::FinalizedStream;
use crate::transcripts::TranscriptHost;
use cairn_db::storage::RowExt;
use cairn_domain::ContextTokenState;
use cairn_models::types::usage::ProviderUsageSnapshot;
use cairn_models::wire::claude_stream::{ProviderDepletion, RateLimitInfo};
use cairn_models::wire::ProviderRefusal;
use std::sync::{Arc, Mutex};

#[test]
fn a_credit_depletion_reaches_the_terminal_hold_as_credits() {
    let host = RecordingHost::default();
    dispatch_claude_result(
        &host,
        true,
        &serde_json::json!({"api_error_status": 429}),
        ClaudeResultContext {
            pending_depletion: Some(ProviderDepletion::Credits),
            block_recorded: false,
            ..Default::default()
        },
        0,
    );
    assert_eq!(
        *host.calls.lock().unwrap(),
        ["provider_limit:Credits:false:None"]
    );
}

#[derive(Default)]
struct RecordingHost {
    calls: Mutex<Vec<String>>,
    snapshots: Mutex<Vec<ContextTokenState>>,
    events: Mutex<Vec<EventInsert>>,
    refusals: Mutex<Vec<String>>,
    handle_refusals: bool,
}

impl RecordingHost {
    fn record(&self, call: String) {
        self.calls.lock().unwrap().push(call);
    }
}

impl TranscriptHost for RecordingHost {
    fn insert_event(&self, event: EventInsert) -> Result<bool, String> {
        self.events.lock().unwrap().push(event);
        Ok(true)
    }
    fn finalize_stream(
        &self,
        _stream_id: &str,
        _version: i32,
        _event: Option<TranscriptEvent>,
        _counts: TokenCounts,
    ) -> Result<FinalizedStream, String> {
        Err("no streaming in this script".to_string())
    }
    fn streams_changed(&self, _action: &str) {}
    fn event_committed(&self, _id: &str, _kind: &str, _data: &str, _counts: TokenCounts) {}
}

impl ClaudeHost for RecordingHost {
    fn transcripts(&self) -> &dyn TranscriptHost {
        self
    }
    fn stop_process(&self) {}
    fn credential_rejected(&self) {}
    fn credential_acknowledged(&self, _generation: u64) {}
    fn error(&self, _message: &str) {}
    fn startup_rejected(&self, _message: &str) {}
    fn first_output(&self) {}
    fn initialized(&self) {}
    fn capture_output(&self, _output: serde_json::Value) {}
    fn rate_limit(&self, _snapshot: ProviderUsageSnapshot, info: Option<&RateLimitInfo>) -> bool {
        let blocking = info.is_none_or(|info| info.is_blocking());
        self.record(format!("rate_limit:{blocking}"));
        blocking
    }
    fn provider_limit_result(&self, report: ProviderLimitReport<'_>) -> bool {
        let ProviderLimitReport {
            depletion,
            block_recorded,
            blocking_reset,
            tool_in_flight,
            ..
        } = report;
        self.record(format!(
            "provider_limit:{depletion:?}:{block_recorded}:{blocking_reset:?}"
        ));
        if tool_in_flight {
            self.record("tool_in_flight".to_string());
        }
        true
    }
    fn provider_refusal(&self, refusal: &ProviderRefusal) -> bool {
        self.record(format!("provider_refusal:{}", refusal.kind.as_str()));
        self.refusals.lock().unwrap().push(refusal.message.clone());
        self.handle_refusals
    }
    fn context_snapshot(&self, snapshot: ContextTokenState) {
        self.snapshots.lock().unwrap().push(snapshot);
    }
    fn native_compaction(&self, compaction: NativeCompaction) {
        self.record(format!(
            "native_compaction:{:?}:{:?}",
            compaction.trigger, compaction.pre_tokens
        ));
    }
    fn complete(&self, _outcome: ClaudeTurnOutcome, context: ClaudeTurnContext) {
        let _ = context;
        self.record("complete".to_string());
    }
    fn artifact_handoff(&self) {}
    fn interrupt(&self) -> Result<(), String> {
        Ok(())
    }
    fn recover_watchdog(
        &self,
        _identity: &crate::runs::watchdog_ledger::WatchdogIdentity,
        _now: i64,
    ) -> Result<(), String> {
        Ok(())
    }
    fn eof(&self, report: ClaudeEof) {
        self.record(format!(
            "eof:handled={}:blocking={}",
            report.depletion_handled, report.evidence.saw_blocking_rate_limit
        ));
    }
}

async fn run_script_host(lines: &[&str], selected_model: Option<String>) -> Arc<RecordingHost> {
    let db = Arc::new(cairn_db::storage::migrated_test_db("claude-depletion-order.db").await);
    let host = Arc::new(RecordingHost::default());
    let runtime = ClaudeRuntime {
        process_state: Arc::new(AgentProcessState::default()),
        emitter: Arc::new(cairn_platform::services::emitter::CapturingEmitter::default()),
        boot_id: "boot".to_string(),
        host: host.clone(),
    };
    let stdout = format!("{}\n", lines.join("\n"));
    std::thread::spawn(move || {
        ClaudeRuntime::reader_thread(
            &runtime,
            "run-depletion",
            None,
            selected_model,
            false,
            Box::new(std::io::Cursor::new(stdout.into_bytes())),
            None,
            db,
        );
    })
    .join()
    .expect("reader thread");
    host
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_ending_in_a_result_leaves_no_live_lease() {
    let db = Arc::new(cairn_db::storage::migrated_test_db("claude-result-disarms.db").await);
    db.execute_batch(
        "INSERT INTO sessions (id, chat_id, backend, status, sequence, created_at, updated_at)
               VALUES ('sess-1', 'chat', 'claude', 'open', 1, 1, 1);
             INSERT INTO runs (id, status, session_id, created_at, updated_at, start_mode)
               VALUES ('run-1', 'live', 'sess-1', 1, 1, 'new');",
    )
    .await
    .unwrap();
    let host = Arc::new(RecordingHost::default());
    let process_state = Arc::new(AgentProcessState::default());
    process_state.processes.lock().unwrap().register(
        "run-1".to_string(),
        crate::agent_process::process::RunHandle::test_handle(Some("sess-1"), None),
    );
    process_state.set_current_turn_id("run-1", Some("turn-1"));
    let runtime = ClaudeRuntime {
        process_state,
        emitter: Arc::new(cairn_platform::services::emitter::CapturingEmitter::default()),
        boot_id: "boot".to_string(),
        host,
    };
    let stdout = [
        r#"{"type":"assistant","uuid":"a1","session_id":"s1","message":{"role":"assistant","content":[{"type":"text","text":"done"}]}}"#,
        r#"{"type":"result","subtype":"success","session_id":"s1","is_error":false,"result":"done"}"#,
    ]
    .join("\n")
        + "\n";
    let reader_db = db.clone();
    std::thread::spawn(move || {
        ClaudeRuntime::reader_thread(
            &runtime,
            "run-1",
            Some("sess-1".to_string()),
            None,
            false,
            Box::new(std::io::Cursor::new(stdout.into_bytes())),
            None,
            reader_db,
        );
    })
    .join()
    .expect("reader thread");

    let leases = db
        .query_all(
            "SELECT provider_turn_id, state, COALESCE(terminal_reason, '')
                   FROM codex_watchdog_leases",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        leases,
        [(
            "turn-1".to_string(),
            "disarmed".to_string(),
            "provider_turn_completed".to_string()
        )]
    );
}

async fn run_script(lines: &[&str]) -> Vec<String> {
    let host = run_script_host(lines, None).await;
    let calls = host.calls.lock().unwrap().clone();
    calls
}

#[tokio::test]
async fn a_cli_compaction_reaches_the_host_and_the_transcript() {
    let boundary = serde_json::json!({
        "type": "system", "subtype": "compact_boundary", "session_id": "s1",
        "uuid": "u1",
        "compact_metadata": {"trigger": "auto", "pre_tokens": 412_345},
    })
    .to_string();
    let host = run_script_host(&[&boundary], None).await;
    assert!(host
        .calls
        .lock()
        .unwrap()
        .contains(&"native_compaction:Some(\"auto\"):Some(412345)".to_string()));
    assert!(host
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|event| event.event_type == "system:compact_boundary"));
}

#[tokio::test]
async fn a_cli_compaction_forgets_which_affordances_the_agent_was_shown() {
    let db = Arc::new(cairn_db::storage::migrated_test_db("claude-compact-seen.db").await);
    let process_state = Arc::new(AgentProcessState::default());
    process_state.processes.lock().unwrap().register(
        "run-1".to_string(),
        crate::agent_process::process::RunHandle::test_handle(None, None),
    );
    process_state.mark_affordances_seen("run-1", &[7]);
    assert_eq!(process_state.affordances_seen("run-1").len(), 1);
    let runtime = ClaudeRuntime {
        process_state: process_state.clone(),
        emitter: Arc::new(cairn_platform::services::emitter::CapturingEmitter::default()),
        boot_id: "boot".to_string(),
        host: Arc::new(RecordingHost::default()),
    };
    let line = "{\"type\":\"system\",\"subtype\":\"compact_boundary\",\"session_id\":\"s1\",\"uuid\":\"u1\"}\n";
    let forgotten = process_state
        .processes
        .lock()
        .unwrap()
        .get("run-1")
        .unwrap()
        .seen_affordances
        .clone();
    std::thread::spawn(move || {
        ClaudeRuntime::reader_thread(
            &runtime,
            "run-1",
            None,
            None,
            false,
            Box::new(std::io::Cursor::new(line.as_bytes().to_vec())),
            None,
            db,
        );
    })
    .join()
    .expect("reader thread");
    assert!(forgotten.lock().unwrap().is_empty());
}

#[tokio::test]
async fn init_carries_the_captured_launch_selection_without_a_mutable_process_lookup() {
    let init = serde_json::json!({
        "type": "system", "subtype": "init", "session_id": "s1",
        "model": "claude-opus-4-7",
        "tools": crate::agent_process::toolkits::CORE_VERBS,
    })
    .to_string();
    let host = run_script_host(&[&init], Some("opus".into())).await;
    let events = host.events.lock().unwrap();
    let init = events
        .iter()
        .find(|event| event.event_type == "system:init")
        .unwrap();
    assert_eq!(init.selected_model.as_deref(), Some("opus"));
    assert!(init.data.contains("claude-opus-4-7"));
}

#[tokio::test]
async fn the_live_gauge_reads_the_window_of_the_model_the_cli_reported() {
    let db = Arc::new(cairn_db::storage::migrated_test_db("claude-reported-model.db").await);
    let host = Arc::new(RecordingHost::default());
    let process_state = Arc::new(AgentProcessState::default());
    process_state.processes.lock().unwrap().register(
        "run-reported".to_string(),
        crate::agent_process::process::RunHandle::test_handle(None, None),
    );
    let runtime = ClaudeRuntime {
        process_state,
        emitter: Arc::new(cairn_platform::services::emitter::CapturingEmitter::default()),
        boot_id: "boot".to_string(),
        host: host.clone(),
    };
    let init = serde_json::json!({
        "type": "system",
        "subtype": "init",
        "session_id": "s1",
        "model": "claude-opus-5-5",
        "tools": crate::agent_process::toolkits::CORE_VERBS,
    });
    let delta = serde_json::json!({
        "type": "stream_event",
        "session_id": "s1",
        "event": {
            "type": "message_delta",
            "delta": {},
            "usage": {
                "input_tokens": 4,
                "cache_read_input_tokens": 100_000,
                "cache_creation_input_tokens": 16_000,
                "output_tokens": 996
            }
        }
    });
    let stdout = format!("{init}\n{delta}\n");
    std::thread::spawn(move || {
        ClaudeRuntime::reader_thread(
            &runtime,
            "run-reported",
            None,
            None,
            false,
            Box::new(std::io::Cursor::new(stdout.into_bytes())),
            None,
            db,
        );
    })
    .join()
    .expect("reader thread");

    let snapshots = host.snapshots.lock().unwrap().clone();
    let [snapshot] = snapshots.as_slice() else {
        panic!("expected one live snapshot, got {snapshots:?}");
    };
    assert_eq!(snapshot.used_tokens, 117_000);
    assert_eq!(snapshot.model.as_deref(), Some("claude-opus-5-5"));
    assert_eq!(snapshot.context_window, Some(1_000_000));
}

#[tokio::test]
async fn the_live_gauge_adopts_the_window_a_result_reports() {
    let db = Arc::new(cairn_db::storage::migrated_test_db("claude-reported-window.db").await);
    let host = Arc::new(RecordingHost::default());
    let process_state = Arc::new(AgentProcessState::default());
    process_state.processes.lock().unwrap().register(
        "run-window".to_string(),
        crate::agent_process::process::RunHandle::test_handle(None, None),
    );
    let runtime = ClaudeRuntime {
        process_state: process_state.clone(),
        emitter: Arc::new(cairn_platform::services::emitter::CapturingEmitter::default()),
        boot_id: "boot".to_string(),
        host: host.clone(),
    };
    let init = serde_json::json!({
        "type": "system",
        "subtype": "init",
        "session_id": "s1",
        "model": "claude-sonnet-5",
        "tools": crate::agent_process::toolkits::CORE_VERBS,
    });
    let delta = serde_json::json!({
        "type": "stream_event",
        "session_id": "s1",
        "event": {
            "type": "message_delta",
            "delta": {},
            "usage": {
                "input_tokens": 4,
                "cache_read_input_tokens": 170_000,
                "cache_creation_input_tokens": 0,
                "output_tokens": 996
            }
        }
    });
    let result = serde_json::json!({
        "type": "result",
        "subtype": "success",
        "session_id": "s1",
        "is_error": false,
        "result": "done",
        "modelUsage": {
            "claude-sonnet-5": {"contextWindow": 1_000_000, "maxOutputTokens": 64_000}
        }
    });
    let stdout = format!("{init}\n{delta}\n{result}\n{delta}\n");
    std::thread::spawn(move || {
        ClaudeRuntime::reader_thread(
            &runtime,
            "run-window",
            None,
            None,
            false,
            Box::new(std::io::Cursor::new(stdout.into_bytes())),
            None,
            db,
        );
    })
    .join()
    .expect("reader thread");

    assert_eq!(
        process_state.reported_model_and_window("run-window"),
        (Some("claude-sonnet-5".to_string()), Some(1_000_000))
    );
    let windows: Vec<Option<i64>> = host
        .snapshots
        .lock()
        .unwrap()
        .iter()
        .map(|snapshot| snapshot.context_window)
        .collect();
    assert_eq!(windows.first(), Some(&Some(200_000)), "{windows:?}");
    assert_eq!(windows.last(), Some(&Some(1_000_000)), "{windows:?}");
}

#[tokio::test]
async fn a_credits_message_before_a_generic_error_result_holds() {
    let calls = run_script(&[
        r#"{"type":"assistant","uuid":"a1","session_id":"s1","is_api_error_message":true,"api_error_status":429,"error_details":"credits_required","message":{"role":"assistant","content":[{"type":"text","text":"Manage credits with /usage-credits"}]}}"#,
        r#"{"type":"result","subtype":"success","session_id":"s1","is_error":true,"result":"You're out of usage credits."}"#,
    ])
    .await;
    assert_eq!(
        calls,
        [
            "provider_limit:Credits:false:None",
            "eof:handled=true:blocking=true"
        ]
    );
}

#[tokio::test]
async fn a_consumer_terms_refusal_holds_as_terms_acceptance() {
    const REFUSAL: &str = "API Error: 400 We've updated our Consumer Terms and Privacy Policy. You'll need to accept them in claude.ai with the email in /status to continue.";
    let assistant = serde_json::json!({
        "type": "assistant", "uuid": "a1", "session_id": "s1",
        "is_api_error_message": true, "api_error_status": 400,
        "message": {"role": "assistant", "content": [{"type": "text", "text": REFUSAL}]}
    })
    .to_string();
    let result = serde_json::json!({
        "type": "result", "subtype": "success", "session_id": "s1",
        "is_error": true, "api_error_status": 400, "result": REFUSAL
    })
    .to_string();
    let calls = run_script(&[&assistant, &result]).await;
    assert_eq!(
        calls,
        [
            "provider_limit:TermsAcceptance:false:None",
            "eof:handled=true:blocking=true"
        ]
    );

    let calls = run_script(&[
        r#"{"type":"result","subtype":"success","session_id":"s1","is_error":true,"api_error_status":400,"result":"API Error: 400 prompt is too long"}"#,
    ])
    .await;
    assert_eq!(calls, ["complete", "eof:handled=false:blocking=false"]);
}

#[tokio::test]
async fn a_blocking_exit_without_a_result_reaches_eof_unhandled() {
    let calls = run_script(&[
        r#"{"type":"rate_limit_event","rate_limit_info":{"status":"rejected","resetsAt":4102444800}}"#,
    ])
    .await;
    assert_eq!(
        calls,
        ["rate_limit:true", "eof:handled=false:blocking=true"]
    );
}

#[tokio::test]
async fn nonblocking_event_does_not_supply_a_terminal_hold_boundary() {
    let calls = run_script(&[
        r#"{"type":"rate_limit_event","rate_limit_info":{"status":"allowed","resetsAt":4102444800}}"#,
        r#"{"type":"result","subtype":"success","session_id":"s1","is_error":true,"api_error_status":429}"#,
    ]).await;
    assert_eq!(
        calls,
        [
            "rate_limit:false",
            "provider_limit:RollingWindow { resets_at: None }:false:None",
            "eof:handled=true:blocking=true"
        ]
    );
}

#[tokio::test]
async fn a_limit_with_an_unanswered_tool_call_reports_the_tool_in_flight() {
    let fixture = include_str!("../../../tests/fixtures/claude_limit_tool_in_flight.jsonl");
    let calls = run_script(&fixture.lines().collect::<Vec<_>>()).await;
    assert_eq!(
        calls,
        [
            "provider_limit:RollingWindow { resets_at: None }:false:None",
            "tool_in_flight",
            "eof:handled=true:blocking=true",
        ]
    );
}

#[tokio::test]
async fn a_limit_after_the_tool_result_does_not_report_a_tool_in_flight() {
    let fixture = include_str!("../../../tests/fixtures/claude_limit_tool_answered.jsonl");
    let calls = run_script(&fixture.lines().collect::<Vec<_>>()).await;
    assert_eq!(
        calls,
        [
            "provider_limit:RollingWindow { resets_at: None }:false:None",
            "eof:handled=true:blocking=true",
        ]
    );
}

#[test]
fn lookalike_error_and_success_never_enter_provider_hold() {
    let host = RecordingHost::default();
    for (is_error, status) in [(true, 500), (false, 429)] {
        super::dispatch_claude_result(
            &host,
            is_error,
            &serde_json::json!({"api_error_status":status,
                "result":"You've hit your session limit · resets 2:40pm (America/New_York)"}),
            super::ClaudeResultContext::default(),
            1788545269,
        );
    }
    assert_eq!(*host.calls.lock().unwrap(), ["complete", "complete"]);
}

#[test]
fn claude_refusal_dispatches_to_provider_refusal_and_rate_limits_stay_on_hold_path() {
    let handled = RecordingHost {
        handle_refusals: true,
        ..Default::default()
    };
    dispatch_claude_result(
        &handled,
        false,
        &serde_json::json!({}),
        ClaudeResultContext {
            pending_refusal: Some(ProviderRefusal::new(
                cairn_models::wire::ProviderRefusalKind::ClaudeStopReasonRefusal,
                "I cannot help with that.",
            )),
            ..Default::default()
        },
        0,
    );
    assert_eq!(
        *handled.calls.lock().unwrap(),
        ["provider_refusal:claude_stop_reason_refusal"]
    );

    let unhandled = RecordingHost::default();
    dispatch_claude_result(
        &unhandled,
        true,
        &serde_json::json!({"api_error_status": 400}),
        ClaudeResultContext {
            result_text: Some(
                "API Error: 400 Output blocked by content filtering policy".to_string(),
            ),
            ..Default::default()
        },
        0,
    );
    assert_eq!(
        *unhandled.calls.lock().unwrap(),
        ["provider_refusal:claude_policy_safeguard", "complete"]
    );

    let rate_limited = RecordingHost {
        handle_refusals: true,
        ..Default::default()
    };
    dispatch_claude_result(
        &rate_limited,
        true,
        &serde_json::json!({"api_error_status": 429}),
        ClaudeResultContext {
            result_text: Some("You've hit your session limit".to_string()),
            ..Default::default()
        },
        0,
    );
    assert_eq!(
        *rate_limited.calls.lock().unwrap(),
        ["provider_limit:RollingWindow { resets_at: None }:false:None"]
    );
}

async fn run_refusal_fixture(
    fixture: &str,
    handle_refusals: bool,
) -> (Arc<RecordingHost>, Arc<AgentProcessState>) {
    let db = Arc::new(cairn_db::storage::migrated_test_db("claude-refusals.db").await);
    let host = Arc::new(RecordingHost {
        handle_refusals,
        ..Default::default()
    });
    let process_state = Arc::new(AgentProcessState::default());
    process_state.processes.lock().unwrap().register(
        "run-refusal".to_string(),
        crate::agent_process::process::RunHandle::test_handle(None, None),
    );
    process_state.set_current_turn_id("run-refusal", Some("turn-1"));
    let runtime = ClaudeRuntime {
        process_state: process_state.clone(),
        emitter: Arc::new(cairn_platform::services::emitter::CapturingEmitter::default()),
        boot_id: "boot".to_string(),
        host: host.clone(),
    };
    let stdout = fixture.as_bytes().to_vec();
    std::thread::spawn(move || {
        ClaudeRuntime::reader_thread(
            &runtime,
            "run-refusal",
            None,
            None,
            false,
            Box::new(std::io::Cursor::new(stdout)),
            None,
            db,
        );
    })
    .join()
    .expect("reader thread");
    (host, process_state)
}

fn notices(host: &RecordingHost) -> Vec<serde_json::Value> {
    host.events
        .lock()
        .unwrap()
        .iter()
        .filter(|event| event.event_type == "system:message")
        .map(|event| serde_json::from_str(&event.data).unwrap())
        .collect()
}

#[tokio::test]
async fn a_turn_the_cli_recovered_on_a_fallback_model_completes_and_names_the_switch() {
    let (host, state) = run_refusal_fixture(
        include_str!("../../../tests/fixtures/claude_refusal_fallback.jsonl"),
        false,
    )
    .await;
    assert_eq!(
        *host.calls.lock().unwrap(),
        [
            "provider_refusal:claude_stop_reason_refusal",
            "complete",
            "eof:handled=false:blocking=false"
        ]
    );
    assert_eq!(
        state.reported_model_and_window("run-refusal").0.as_deref(),
        Some("claude-opus-5-5")
    );
    let notices = notices(&host);
    let kinds: Vec<_> = notices.iter().map(|n| n["raw"]["kind"].clone()).collect();
    assert_eq!(kinds, ["model_refusal_retry", "model_refusal_fallback"]);
    let content = notices[1]["content"].as_str().unwrap();
    assert!(
        content.contains("claude-opus-5-6 → claude-opus-5-5"),
        "{content}"
    );
    assert!(
        !host
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event.event_type == "user"),
        "the CLI's retry prompt must not read as the operator's words"
    );
}

const SURRENDER: &str = include_str!("../../../tests/fixtures/claude_refusal_surrender.jsonl");

fn stored_text(host: &RecordingHost) -> String {
    let events = host.events.lock().unwrap();
    let data: Vec<_> = events.iter().map(|event| event.data.as_str()).collect();
    data.join("\n")
}

#[tokio::test]
async fn a_safeguard_stop_rolls_over_before_the_same_model_retry_can_answer() {
    let (host, _) = run_refusal_fixture(SURRENDER, true).await;
    assert_eq!(
        *host.calls.lock().unwrap(),
        [
            "provider_refusal:claude_stop_reason_refusal",
            "eof:handled=false:blocking=false"
        ]
    );
    assert_eq!(
        *host.refusals.lock().unwrap(),
        ["Claude refused the request (reasoning_extraction): Declined as model distillation."]
    );
    assert_eq!(notices(&host).len(), 1);
    let stored = stored_text(&host);
    assert!(!stored.contains("won't retry it"), "{stored}");
}

#[tokio::test]
async fn a_retry_nobody_else_can_take_finishes_its_turn_under_a_visible_notice() {
    let (host, _) = run_refusal_fixture(SURRENDER, false).await;
    assert_eq!(
        *host.calls.lock().unwrap(),
        [
            "provider_refusal:claude_stop_reason_refusal",
            "complete",
            "eof:handled=false:blocking=false"
        ]
    );
    assert_eq!(
        notices(&host)[0]["content"],
        "Claude's safeguards stopped this response."
    );
    assert!(stored_text(&host).contains("won't retry it"));
}

#[tokio::test]
async fn a_switch_announced_without_a_retry_completes_even_when_a_failover_is_possible() {
    let fixture: String = include_str!("../../../tests/fixtures/claude_refusal_fallback.jsonl")
        .lines()
        .filter(|line| !line.contains("refusal_retry"))
        .map(|line| format!("{line}\n"))
        .collect();
    let (host, _) = run_refusal_fixture(&fixture, true).await;
    assert_eq!(
        *host.calls.lock().unwrap(),
        ["complete", "eof:handled=false:blocking=false"]
    );
}

#[tokio::test]
async fn a_clean_turn_still_counting_an_earlier_stop_is_not_a_refusal() {
    let fixture: String = [0, 1, 1]
        .map(|stops| {
            format!(
                r#"{{"type":"result","subtype":"success","session_id":"s1","is_error":false,"stop_reason":"end_turn","safety_stops":{stops},"result":"done"}}"#
            ) + "\n"
        })
        .concat();
    let (host, _) = run_refusal_fixture(&fixture, true).await;
    assert_eq!(
        *host.calls.lock().unwrap(),
        [
            "complete",
            "complete",
            "complete",
            "eof:handled=false:blocking=false"
        ]
    );
}

#[tokio::test]
async fn a_turn_refused_without_a_fallback_reaches_the_failover() {
    let (host, _) = run_refusal_fixture(
        include_str!("../../../tests/fixtures/claude_refusal_no_fallback.jsonl"),
        true,
    )
    .await;
    assert_eq!(
        *host.calls.lock().unwrap(),
        [
            "provider_refusal:claude_stop_reason_refusal",
            "eof:handled=false:blocking=false"
        ]
    );
    assert_eq!(
        *host.refusals.lock().unwrap(),
        ["Claude refused the request (frontier_llm): Declined as frontier research."]
    );
}

#[tokio::test]
async fn a_turns_provider_block_is_passed_to_the_terminal_hold() {
    let calls = run_script(&[
        r#"{"type":"rate_limit_event","rate_limit_info":{"status":"rejected","resetsAt":4102444800}}"#,
        r#"{"type":"result","subtype":"success","session_id":"s1","is_error":true,"api_error_status":429}"#,
    ])
    .await;
    assert_eq!(
        calls,
        [
            "rate_limit:true",
            "provider_limit:RollingWindow { resets_at: None }:true:Some(4102444800)",
            "eof:handled=true:blocking=true",
        ]
    );
}
