//! The Antigravity provider against agy 1.5.21's recorded transcripts
//! (`cairn-llm-wire/tests/fixtures/agy_stream/`).

use std::collections::BTreeMap;
use std::io::Write;
use std::sync::{Arc, Mutex};

use super::*;
use crate::interface::session::{AgyHome, AgySpec, ApprovalMode, SecretEnv, SessionStart};
use crate::session::events::{SessionEvent, TurnStatus};
use crate::session::mcp::{McpServer, McpServers};
use crate::wire::agy_stream::AgyUsage;

const MULTI_TURN: &str =
    include_str!("../../../../cairn-llm-wire/tests/fixtures/agy_stream/multi_turn.jsonl");
const CAIRN_RUN: &str =
    include_str!("../../../../cairn-llm-wire/tests/fixtures/agy_stream/cairn_run.jsonl");
const SIGINT: &str =
    include_str!("../../../../cairn-llm-wire/tests/fixtures/agy_stream/sigint_interrupted.jsonl");
const RESUME: &str =
    include_str!("../../../../cairn-llm-wire/tests/fixtures/agy_stream/resume.jsonl");
const SOFT_DENIED: &str =
    include_str!("../../../../cairn-llm-wire/tests/fixtures/agy_stream/mcp_soft_denied.jsonl");

const MULTI_TURN_CONVERSATION: &str = "b6968fdd-1257-49c0-aabc-db143af37c31";

fn ledger(written: u64) -> Arc<Mutex<TurnLedger>> {
    Arc::new(Mutex::new(TurnLedger {
        written,
        ..TurnLedger::default()
    }))
}

fn new_mapper(ledger: &Arc<Mutex<TurnLedger>>) -> AgyEventMapper {
    AgyEventMapper::new(
        &AgyStart::New,
        vec!["cairn".to_string()],
        None,
        ledger.clone(),
    )
}

fn map_all(mapper: &mut AgyEventMapper, transcript: &str) -> Vec<SessionEvent> {
    transcript
        .lines()
        .flat_map(|line| mapper.map_line(line))
        .collect()
}

fn tags(events: &[SessionEvent]) -> Vec<String> {
    events
        .iter()
        .map(|event| {
            serde_json::to_value(event).unwrap()["type"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect()
}

fn turn_ends(events: &[SessionEvent]) -> Vec<(TurnStatus, Option<String>, Option<String>)> {
    events
        .iter()
        .filter_map(|event| match event {
            SessionEvent::TurnComplete {
                status,
                text,
                error,
                ..
            } => Some((*status, text.clone(), error.clone())),
            _ => None,
        })
        .collect()
}

fn usages(events: &[SessionEvent]) -> Vec<Option<crate::wire::TurnUsage>> {
    events
        .iter()
        .filter_map(|event| match event {
            SessionEvent::TurnComplete { usage, .. } => Some(usage.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn two_turns_each_end_once_with_their_own_usage() {
    let ledger = ledger(2);
    let mut mapper = new_mapper(&ledger);
    let events = map_all(&mut mapper, MULTI_TURN);
    assert_eq!(
        tags(&events),
        [
            "started",
            "text_delta",
            "text_delta",
            "text",
            "context_estimate",
            "usage_baseline",
            "turn_complete",
            "text_delta",
            "text_delta",
            "text",
            "context_estimate",
            "usage_baseline",
            "turn_complete"
        ]
    );
    assert!(
        matches!(&events[0], SessionEvent::Started { backend_session_id: Some(id), model: Some(model) }
        if id == MULTI_TURN_CONVERSATION && model == "gemini-4-neon-low")
    );
    assert!(matches!(&events[3], SessionEvent::Text { text, .. } if text == "apple\n"));
    let ends = turn_ends(&events);
    assert_eq!(ends.len(), 2);
    assert!(ends
        .iter()
        .all(|(status, text, error)| *status == TurnStatus::Completed
            && text.as_deref() == Some("apple\n")
            && error.is_none()));

    // The second turn is charged only its own share of the cumulative count:
    // 13161 - 10990 uncached input plus 8933 read from cache, 63 - 26 output
    // of which 59 - 24 thinking.
    let usages = usages(&events);
    let first = usages[0].as_ref().unwrap();
    assert_eq!(first.prompt_tokens, Some(10990));
    assert_eq!(first.completion_tokens, Some(26));
    assert_eq!(first.reasoning_tokens, Some(24));
    let second = usages[1].as_ref().unwrap();
    assert_eq!(second.prompt_tokens, Some(2171 + 8933));
    assert_eq!(second.completion_tokens, Some(37));
    assert_eq!(second.reasoning_tokens, Some(35));

    // What the caller persists for the next process in this conversation,
    // reported just before the turn it closes.
    let last = Some(AgyUsage {
        input_tokens: Some(13161),
        output_tokens: Some(63),
        thinking_tokens: Some(59),
        cache_read_tokens: Some(8933),
        total_tokens: Some(13224),
    });
    assert_eq!(mapper.usage_baseline(), last);
    assert!(matches!(
        &events[events.len() - 2],
        SessionEvent::UsageBaseline { cumulative } if *cumulative == last
    ));
    assert_eq!(mapper.conversation_id(), Some(MULTI_TURN_CONVERSATION));
    assert!(mapper.end_of_stream().is_empty(), "nothing was owed");
}

#[test]
fn a_real_cairn_run_reads_as_a_tool_call_and_result_with_per_call_estimates() {
    let ledger = ledger(1);
    let mut mapper = new_mapper(&ledger);
    let events = map_all(&mut mapper, CAIRN_RUN);
    let calls: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            SessionEvent::ToolCall {
                id, name, input, ..
            } => Some((id.clone(), name.clone(), input.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(calls.len(), 1, "ACTIVE then DONE is one call");
    let (id, name, input) = &calls[0];
    assert_eq!(name, "mcp__cairn__run");
    assert_eq!(id, "7c635533-4371-46f3-afaf-a120749e05c0:2");
    assert_eq!(
        input["commands"][0]["command"],
        "printf AGY_REAL_TERMINAL_RUN_7967"
    );
    assert!(events.iter().any(|event| matches!(event,
        SessionEvent::ToolResult { tool_use_id, content, is_error: false }
            if tool_use_id == id && content.contains("AGY_REAL_TERMINAL_RUN_7967"))));

    // Each finished model call's estimate (input + cache read + output), and
    // never the cumulative result's 22964.
    let estimates: Vec<u64> = events
        .iter()
        .filter_map(|event| match event {
            SessionEvent::ContextEstimate {
                last_model_call_tokens,
            } => Some(*last_model_call_tokens),
            _ => None,
        })
        .collect();
    assert_eq!(estimates, [11358, 11606]);
    let ends = turn_ends(&events);
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].0, TurnStatus::Completed);
}

/// A finished tool step with no `output`, as agy reports a native search (the
/// recorded run's own finished step with its output removed), says so rather
/// than recording an empty result.
#[test]
fn a_finished_step_without_output_reads_as_not_reported() {
    let ledger = ledger(1);
    let mut mapper = new_mapper(&ledger);
    let stripped: Vec<String> = CAIRN_RUN
        .lines()
        .map(|line| {
            let mut value: serde_json::Value = serde_json::from_str(line).unwrap();
            if let Some(info) = value
                .pointer_mut("/step_update/tool_info")
                .and_then(serde_json::Value::as_object_mut)
            {
                info.remove("output");
            }
            value.to_string()
        })
        .collect();
    let events = map_all(&mut mapper, &stripped.join("\n"));
    let results: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            SessionEvent::ToolResult {
                content, is_error, ..
            } => Some((content.as_str(), *is_error)),
            _ => None,
        })
        .collect();
    assert_eq!(results, [("(result not reported by agy)", false)]);
}

#[test]
fn sigint_reads_as_the_interrupt_cairn_asked_for_and_retires_the_process() {
    let ledger = ledger(1);
    ledger.lock().unwrap().interrupt = Some(InterruptCause::OperatorStop);
    let mut mapper = new_mapper(&ledger);
    let events = map_all(&mut mapper, SIGINT);
    let ends = turn_ends(&events);
    assert_eq!(ends.len(), 1);
    let (status, text, error) = &ends[0];
    assert_eq!(*status, TurnStatus::Interrupted);
    assert!(text.is_none());
    assert!(error.as_deref().unwrap().contains("operator_stop"));
    let ledger = ledger.lock().unwrap();
    assert!(ledger.interrupt.is_none(), "the interrupt was answered");
    assert!(ledger.retired.is_some(), "SIGINT ends the process");
}

#[test]
fn a_soft_denied_cairn_call_fails_the_turn_despite_success() {
    let ledger = ledger(1);
    let mut mapper = new_mapper(&ledger);
    let events = map_all(&mut mapper, SOFT_DENIED);
    assert!(events.iter().any(|event| matches!(event,
        SessionEvent::ToolResult { is_error: true, content, .. } if content.starts_with("permission check failed"))));
    let ends = turn_ends(&events);
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].0, TurnStatus::Failed);
    assert!(ends[0].1.is_none(), "a failed turn's text is not a result");
    assert!(ledger.lock().unwrap().retired.is_some());
}

#[test]
fn a_resumed_turn_is_charged_against_the_recorded_baseline_or_left_unknown() {
    let recorded = AgyUsage {
        input_tokens: Some(13161),
        output_tokens: Some(63),
        thinking_tokens: Some(59),
        cache_read_tokens: Some(8933),
        total_tokens: Some(13224),
    };
    let resume = AgyStart::Resume {
        conversation_id: MULTI_TURN_CONVERSATION.to_string(),
    };
    let servers = vec!["cairn".to_string()];

    let mut mapper = AgyEventMapper::new(&resume, servers.clone(), Some(recorded), ledger(1));
    let usage = usages(&map_all(&mut mapper, RESUME))[0].clone().unwrap();
    assert_eq!(usage.prompt_tokens, Some(2309 + 9055));
    assert_eq!(usage.completion_tokens, Some(34));
    assert_eq!(usage.reasoning_tokens, Some(32));

    // No record: the cumulative figure is not charged to one turn.
    let mut unrecorded = AgyEventMapper::new(&resume, servers, None, ledger(1));
    let events = map_all(&mut unrecorded, RESUME);
    assert_eq!(usages(&events), [None]);
    assert_eq!(turn_ends(&events)[0].0, TurnStatus::Completed);
    assert_eq!(
        unrecorded.usage_baseline().unwrap().input_tokens,
        Some(15470),
        "the count is learned for the next turn"
    );
}

#[test]
fn a_resumed_process_naming_another_conversation_is_reported() {
    let resume = AgyStart::Resume {
        conversation_id: "some-other-conversation".to_string(),
    };
    let mut mapper = AgyEventMapper::new(&resume, vec!["cairn".to_string()], None, ledger(1));
    let events = map_all(&mut mapper, RESUME);
    assert!(matches!(
        &events[0],
        SessionEvent::Error {
            will_retry: false,
            ..
        }
    ));
    let ends = turn_ends(&events);
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].0, TurnStatus::Failed);
}

#[test]
fn a_signed_out_result_is_refused_whether_the_process_opened_or_resumed() {
    // The result agy 1.5.21 printed on the operator's Mac after signing out;
    // its "authentication required" advice went to stderr, not here.
    let signed_out = serde_json::json!({"event": "result", "result": {
        "conversation_id": "", "status": "ERROR", "response": "",
        "finished_reason": "error",
        "error": "authentication failed or timed out"
    }})
    .to_string();
    let resume = AgyStart::Resume {
        conversation_id: MULTI_TURN_CONVERSATION.to_string(),
    };
    for start in [AgyStart::New, resume] {
        let mut mapper = AgyEventMapper::new(&start, vec!["cairn".to_string()], None, ledger(1));
        let events = mapper.map_line(&signed_out);
        assert!(
            events.iter().any(|event| matches!(
                event,
                SessionEvent::ProviderRefused {
                    refusal: crate::wire::agy_stream::ProviderRefusal::AuthenticationRequired,
                    ..
                }
            )),
            "{start:?}: {events:?}"
        );
        assert_eq!(turn_ends(&events)[0].0, TurnStatus::Failed);
    }
}

/// A conversation recorded under the operator's personal agy is not in
/// Cairn's private home; agy's not-found error says which conversation, and
/// Cairn adds why. A new conversation's errors are left as agy wrote them.
#[test]
fn a_resumed_conversation_agy_cannot_find_is_explained() {
    let not_found = serde_json::json!({"event": "result", "result": {
        "conversation_id": MULTI_TURN_CONVERSATION, "status": "ERROR", "response": "",
        "finished_reason": "error",
        "error": format!("conversation \"{MULTI_TURN_CONVERSATION}\" not found")
    }})
    .to_string();
    let error_of = |start: &AgyStart| {
        let mut mapper = AgyEventMapper::new(start, vec!["cairn".to_string()], None, ledger(1));
        mapper
            .map_line(&not_found)
            .into_iter()
            .find_map(|event| match event {
                SessionEvent::TurnComplete { status, error, .. } => {
                    assert_eq!(status, TurnStatus::Failed);
                    error
                }
                _ => None,
            })
            .expect("a failed turn with its error")
    };
    let resumed = error_of(&AgyStart::Resume {
        conversation_id: MULTI_TURN_CONVERSATION.to_string(),
    });
    assert!(resumed.contains("not found"), "{resumed}");
    assert!(
        resumed.ends_with(events::MISSING_CONVERSATION_NOTE),
        "{resumed}"
    );
}

#[test]
fn end_of_stream_is_never_success() {
    // A message was written and no result came: the turn failed.
    let owed = ledger(1);
    let mut mapper = new_mapper(&owed);
    let mut events = map_all(
        &mut mapper,
        MULTI_TURN
            .lines()
            .take(3)
            .collect::<Vec<_>>()
            .join("\n")
            .as_str(),
    );
    events.extend(mapper.end_of_stream());
    let ends = turn_ends(&events);
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].0, TurnStatus::Failed);
    assert!(ends[0].2.as_deref().unwrap().contains("mid-turn"));
    assert!(mapper.end_of_stream().is_empty(), "reported once");

    // Two messages written (the second queued behind the first): each gets
    // its own end.
    let queued = ledger(2);
    let mut mapper = new_mapper(&queued);
    let ends = turn_ends(&mapper.end_of_stream());
    assert_eq!(ends.len(), 2);
    assert!(ends
        .iter()
        .all(|(status, ..)| *status == TurnStatus::Failed));

    // Nothing written: a process that exits idle owes nothing.
    let idle = ledger(0);
    assert!(new_mapper(&idle).end_of_stream().is_empty());
    assert!(idle.lock().unwrap().retired.is_some());

    // An interrupt outstanding: the exit is its unacknowledged answer.
    let interrupted = ledger(1);
    interrupted.lock().unwrap().interrupt = Some(InterruptCause::DurablePark);
    let ends = turn_ends(&new_mapper(&interrupted).end_of_stream());
    assert_eq!(ends[0].0, TurnStatus::Interrupted);
    assert!(ends[0].2.as_deref().unwrap().contains("durable_park"));
}

#[test]
fn a_process_not_under_per_rule_review_is_refused() {
    let blanket = MULTI_TURN.replacen("\"request-review\"", "\"always-proceed\"", 1);
    let ledger = ledger(2);
    let mut mapper = new_mapper(&ledger);
    let events = map_all(&mut mapper, &blanket);
    assert!(events.iter().any(|event| matches!(event,
        SessionEvent::Error { will_retry: false, message } if message.contains("always-proceed"))));
    assert!(turn_ends(&events)
        .iter()
        .all(|(status, ..)| *status == TurnStatus::Failed));
    assert!(ledger.lock().unwrap().retired.is_some());
}

#[test]
fn an_unreadable_line_is_reported_and_settles_nothing() {
    let ledger = ledger(1);
    let mut mapper = new_mapper(&ledger);
    let events = mapper.map_line(r#"{"event":"result","result":{"conversation_"#);
    assert!(matches!(
        &events[..],
        [SessionEvent::Error {
            will_retry: true,
            ..
        }]
    ));
    assert_eq!(ledger.lock().unwrap().settled, 0);
}

// ---- control ----------------------------------------------------------

#[derive(Clone, Default)]
struct Pipe(Arc<Mutex<Vec<u8>>>);

impl Write for Pipe {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Pipe {
    fn messages(&self) -> Vec<String> {
        String::from_utf8(self.0.lock().unwrap().clone())
            .unwrap()
            .lines()
            .map(|line| {
                let value: serde_json::Value = serde_json::from_str(line).unwrap();
                assert_eq!(value["event"], "user");
                value["message"]["content"].as_str().unwrap().to_string()
            })
            .collect()
    }
}

struct BrokenPipe;

impl Write for BrokenPipe {
    fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
        Err(std::io::ErrorKind::BrokenPipe.into())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A process that records the signals it is sent.
struct Signalled(Arc<Mutex<u32>>);

impl cairn_platform::services::process::ChildProcess for Signalled {
    fn id(&self) -> u32 {
        1
    }
    fn take_stdout(&mut self) -> Option<Box<dyn std::io::BufRead + Send>> {
        None
    }
    fn take_stderr(&mut self) -> Option<Box<dyn std::io::BufRead + Send>> {
        None
    }
    fn take_stdin(&mut self) -> Option<Box<dyn Write + Send>> {
        None
    }
    fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        Ok(None)
    }
    fn kill(&mut self) -> std::io::Result<()> {
        Ok(())
    }
    fn interrupt(&mut self) -> std::io::Result<()> {
        *self.0.lock().unwrap() += 1;
        Ok(())
    }
}

fn open_control(
    stdin: impl Write + Send + 'static,
) -> (AgyControl, Arc<Mutex<TurnLedger>>, Arc<Mutex<u32>>) {
    let signals = Arc::new(Mutex::new(0));
    let process: ProcessHandle = Arc::new(Mutex::new(Some(Box::new(Signalled(signals.clone())))));
    let ledger = Arc::new(Mutex::new(TurnLedger::default()));
    (
        AgyControl::new(Box::new(stdin), process, ledger.clone()),
        ledger,
        signals,
    )
}

fn input<'a>(content: &'a MessageContent, author: InputAuthor) -> SessionInput<'a> {
    SessionInput {
        content,
        session_id: "cairn-session",
        parent_tool_use_id: None,
        author,
    }
}

#[test]
fn only_the_operators_words_reach_agy_unlabelled() {
    let pipe = Pipe::default();
    let (mut control, ledger, _) = open_control(pipe.clone());
    control
        .open_turn(&MessageContent::text("build it"), InputAuthor::Operator)
        .unwrap();
    control
        .send(&input(
            &MessageContent::text("peer says hi"),
            InputAuthor::Cairn,
        ))
        .unwrap();
    assert_eq!(
        pipe.messages(),
        [
            "build it".to_string(),
            format!("{RELAYED_LABEL}\n\npeer says hi")
        ]
    );
    assert_eq!(ledger.lock().unwrap().written, 2);
}

#[test]
fn what_the_wire_cannot_carry_is_refused_and_not_counted() {
    let pipe = Pipe::default();
    let (mut control, ledger, _) = open_control(pipe.clone());
    let mut with_image = MessageContent::text("look");
    with_image.images.push(crate::wire::MessageImage {
        mime_type: "image/png".to_string(),
        bytes: vec![0],
    });
    assert!(control
        .open_turn(&with_image, InputAuthor::Operator)
        .is_err());
    assert!(control
        .open_turn(&MessageContent::text("  "), InputAuthor::Operator)
        .is_err());
    let text = MessageContent::text("x");
    let reply = SessionInput {
        parent_tool_use_id: Some("tool-1"),
        ..input(&text, InputAuthor::Operator)
    };
    assert!(control.send(&reply).is_err());
    assert!(control.set_model("gemini-4-neon-high").is_err());
    assert!(control.set_permission_mode("always-proceed").is_err());
    assert!(pipe.messages().is_empty());
    assert_eq!(ledger.lock().unwrap().written, 0);

    // A failed write stays the caller's to keep: it is not owed a turn.
    let (mut broken, ledger, _) = open_control(BrokenPipe);
    assert!(broken
        .open_turn(&MessageContent::text("hello"), InputAuthor::Operator)
        .is_err());
    assert_eq!(ledger.lock().unwrap().written, 0);
}

#[test]
fn a_retired_process_takes_no_more_messages() {
    let pipe = Pipe::default();
    let (mut control, ledger, _) = open_control(pipe.clone());
    ledger.lock().unwrap().retired = Some("the turn was interrupted".to_string());
    let error = control
        .open_turn(&MessageContent::text("again"), InputAuthor::Operator)
        .unwrap_err();
    assert!(error.contains("resumed by its id"));
    assert!(pipe.messages().is_empty());
}

#[test]
fn an_interrupt_signals_a_running_turn_and_says_the_process_exits() {
    let (mut control, ledger, signals) = open_control(Pipe::default());
    // Idle: nothing to stop, nothing signalled.
    assert_eq!(
        control.interrupt(InterruptCause::OperatorStop).unwrap(),
        InterruptDisposition::SessionStays
    );
    assert_eq!(*signals.lock().unwrap(), 0);

    control
        .open_turn(&MessageContent::text("work"), InputAuthor::Operator)
        .unwrap();
    assert_eq!(
        control.interrupt(InterruptCause::OperatorStop).unwrap(),
        InterruptDisposition::ProcessExits
    );
    assert_eq!(*signals.lock().unwrap(), 1);
    assert_eq!(
        ledger.lock().unwrap().interrupt,
        Some(InterruptCause::OperatorStop),
        "kept for the turn's end to name; the request is not its acknowledgement"
    );
}

// ---- launch -----------------------------------------------------------

fn spec(start: SessionStart) -> SessionSpec {
    SessionSpec {
        start,
        model: Some("gemini-4-neon-medium".to_string()),
        effort: None,
        approval: ApprovalMode::Allow,
        output_schema: None,
        cwd: "/scratch/run-1".to_string(),
        env: BTreeMap::from([("CAIRN_RUN_ID".to_string(), "run-1".to_string())]),
        mcp: Some(
            McpServers::new(vec![McpServer::cairn_stdio(
                "/bin/cairn-cmd",
                BTreeMap::from([(
                    "CAIRN_HOME_URI".to_string(),
                    "cairn://p/x/1/1/b".to_string(),
                )]),
            )])
            .unwrap(),
        ),
        secrets: SecretEnv::new(),
        account_id: None,
        provider: ProviderSpec::Agy(AgySpec {
            instructions: "# Cairn\n\nYou are an agent.\n".to_string(),
            home: AgyHome {
                private: "/Users/o/.cairn/agy-home".to_string(),
                runner_home: "/Users/o".to_string(),
                cairn_home: "/Users/o/.cairn".to_string(),
            },
            usage_baseline: None,
        }),
    }
}

fn new_start() -> SessionStart {
    SessionStart::New {
        session_id: "cairn-session".to_string(),
    }
}

#[cfg(unix)]
#[test]
fn a_launch_is_the_measured_argv_in_its_residence_with_no_foreign_identity() {
    let launch = AgyCli::plan("/opt/agy", &spec(new_start())).unwrap();
    let args = &launch.config.args;
    let value = |flag: &str| {
        args.iter()
            .position(|arg| arg == flag)
            .map(|index| args[index + 1].as_str())
    };
    assert_eq!(value("--model"), Some("gemini-4-neon-medium"));
    assert_eq!(value("--input-format"), Some("stream-json"));
    assert_eq!(value("--agent"), Some(launch::AGENT_NAME));
    assert!(value("--settings").unwrap().contains("mcp(cairn/*)"));
    assert_eq!(
        launch.config.env.get("HOME").map(String::as_str),
        Some("/Users/o/.cairn/agy-home")
    );
    assert_eq!(launch.home, "/Users/o/.cairn/agy-home");
    assert_eq!(
        launch
            .config
            .env
            .get("AGY_CLI_DISABLE_AUTO_UPDATE")
            .map(String::as_str),
        Some("true")
    );
    assert_eq!(value("--conversation"), None);
    assert_eq!(launch.config.cwd.as_deref(), Some("/scratch/run-1"));
    assert_eq!(launch.servers, ["cairn"]);
    assert!(launch
        .files
        .iter()
        .all(|file| file.dir.starts_with("/scratch/run-1")));
    for name in FOREIGN_IDENTITY_ENV {
        assert!(
            launch
                .config
                .env_remove
                .iter()
                .any(|removed| removed == name),
            "{name}"
        );
    }

    let resumed = AgyCli::plan(
        "/opt/agy",
        &spec(SessionStart::Resume {
            session_id: "cairn-session".to_string(),
            backend_id: MULTI_TURN_CONVERSATION.to_string(),
        }),
    )
    .unwrap();
    assert!(resumed
        .config
        .args
        .windows(2)
        .any(|pair| pair[0] == "--conversation" && pair[1] == MULTI_TURN_CONVERSATION));
}

/// Every launch, new or resumed, turns agy's self-updater off with the one
/// value it honours: the literal `true` (`1` leaves the updater running,
/// google-antigravity/antigravity-cli#1046). A launch overlay cannot replace
/// it.
#[test]
fn every_launch_disables_the_self_updater_with_the_literal_true() {
    let mut overlaid = spec(new_start());
    overlaid
        .env
        .insert("AGY_CLI_DISABLE_AUTO_UPDATE".to_string(), "1".to_string());
    let resume = spec(SessionStart::Resume {
        session_id: "cairn-session".to_string(),
        backend_id: MULTI_TURN_CONVERSATION.to_string(),
    });
    for spec in [spec(new_start()), resume, overlaid] {
        let launch = AgyCli::plan("/opt/agy", &spec).unwrap();
        assert_eq!(
            launch
                .config
                .env
                .get("AGY_CLI_DISABLE_AUTO_UPDATE")
                .map(String::as_str),
            Some("true")
        );
        assert!(!launch
            .config
            .env_remove
            .iter()
            .any(|name| name == "AGY_CLI_DISABLE_AUTO_UPDATE"));
    }
}

#[test]
fn launches_agy_cannot_honour_are_refused() {
    let refused = |mutate: &dyn Fn(&mut SessionSpec)| {
        let mut spec = spec(new_start());
        mutate(&mut spec);
        matches!(AgyCli::plan("/opt/agy", &spec), Err(SessionError::Setup(_)))
    };
    assert!(refused(&|spec| spec.mcp = None), "tool-free");
    assert!(refused(
        &|spec| spec.output_schema = Some(serde_json::json!({}))
    ));
    assert!(
        refused(&|spec| {
            spec.model = Some("gemini-4-carbon".to_string());
            spec.effort = Some("xhigh".to_string());
        }),
        "carbon has no xhigh"
    );
    assert!(
        refused(&|spec| spec.effort = Some("turbo".to_string())),
        "unknown effort"
    );
    assert!(refused(&|spec| spec.model = None), "no default model");
    assert!(refused(
        &|spec| spec.secrets = SecretEnv::new().with("GEMINI_API_KEY", "k")
    ));
    assert!(refused(&|spec| {
        spec.start = SessionStart::Fork {
            session_id: "s".to_string(),
            source_backend_id: "c".to_string(),
        }
    }));
    assert!(refused(&|spec| {
        let ProviderSpec::Agy(agy) = &mut spec.provider else {
            unreachable!()
        };
        agy.instructions = String::new();
    }));
    assert!(refused(&|spec| {
        let ProviderSpec::Agy(agy) = &mut spec.provider else {
            unreachable!()
        };
        agy.home.private = " ".to_string();
    }));
}

#[test]
fn base_models_and_separate_effort_resolve_to_headless_slugs() {
    let model_flag = |model: &str, effort: Option<&str>| {
        let mut s = spec(new_start());
        s.model = Some(model.to_string());
        s.effort = effort.map(str::to_string);
        let launch = AgyCli::plan("/opt/agy", &s).unwrap();
        let args = &launch.config.args;
        assert!(
            !args.iter().any(|arg| arg == "--effort"),
            "family effort composes into --model, not --effort: {args:?}"
        );
        args.windows(2)
            .find_map(|pair| (pair[0] == "--model").then(|| pair[1].clone()))
            .unwrap()
    };

    assert_eq!(model_flag("gemini-4-neon", None), "gemini-4-neon-high");
    assert_eq!(
        model_flag("gemini-4-neon", Some("xhigh")),
        "gemini-4-neon-xhigh"
    );
    assert_eq!(model_flag("gemini-4-carbon", None), "gemini-4-carbon-high");
    assert_eq!(
        model_flag("gemini-4-carbon", Some("low")),
        "gemini-4-carbon-low"
    );
    assert_eq!(
        model_flag("gemini-4-hydrogen", Some("medium")),
        "gemini-4-hydrogen-medium"
    );
    // Legacy suffixed slugs keep their suffix when effort is omitted, and let
    // an explicit effort override it.
    assert_eq!(model_flag("gemini-4-neon-low", None), "gemini-4-neon-low");
    assert_eq!(
        model_flag("gemini-4-neon-low", Some("xhigh")),
        "gemini-4-neon-xhigh"
    );
}

/// A host that is not the operator's machine cannot run agy at all.
#[test]
fn a_host_that_does_not_say_otherwise_refuses_agy() {
    struct Remote;
    impl SessionHost for Remote {
        fn name(&self) -> &str {
            "bgsrv"
        }
        fn resolve_cli(&self, _: crate::interface::session::Cli) -> Result<String, SessionError> {
            unreachable!()
        }
        fn spawn(
            &self,
            _: SpawnConfig,
        ) -> Result<Box<dyn cairn_platform::services::process::ChildProcess>, String> {
            panic!("nothing may be spawned")
        }
        fn place_file(&self, _: &str, _: &str, _: &[u8]) -> Result<String, String> {
            panic!("nothing may be placed")
        }
        fn prepare_codex_home(
            &self,
            _: crate::interface::session::CodexModels<'_>,
        ) -> Result<String, SessionError> {
            unreachable!()
        }
    }
    assert!(matches!(
        AgyCli.open(&Remote, spec(new_start())),
        Err(SessionError::CliNotFound(_))
    ));
}

/// Open through a stand-in process that records its stdin and prints a
/// recorded turn, and read it the way any session is read.
#[cfg(unix)]
#[test]
fn an_opened_session_is_written_and_read_end_to_end() {
    use crate::session::events::{EventReader, ReadEnd};
    use cairn_platform::services::process::{ProcessSpawner, RealProcessSpawner};

    struct StandIn(std::path::PathBuf);
    impl SessionHost for StandIn {
        fn name(&self) -> &str {
            "local"
        }
        fn resolve_cli(&self, _: crate::interface::session::Cli) -> Result<String, SessionError> {
            unreachable!("agy is resolved by resolve_agy, never as a Cli")
        }
        fn resolve_agy(&self) -> Result<String, SessionError> {
            Ok("agy".to_string())
        }
        fn spawn(
            &self,
            config: SpawnConfig,
        ) -> Result<Box<dyn cairn_platform::services::process::ChildProcess>, String> {
            let fixture = self.0.join("turn.jsonl");
            std::fs::write(&fixture, CAIRN_RUN).unwrap();
            let script = format!("head -n 1 > sent.jsonl; cat {}", fixture.display());
            let mut stand_in = SpawnConfig::new("/bin/sh")
                .arg("-c")
                .arg(&script)
                .stdin(true);
            stand_in.cwd = config.cwd.clone();
            RealProcessSpawner.spawn(stand_in)
        }
        fn place_file(&self, dir: &str, name: &str, contents: &[u8]) -> Result<String, String> {
            std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
            let path = std::path::Path::new(dir).join(name);
            std::fs::write(&path, contents).map_err(|e| e.to_string())?;
            Ok(path.to_string_lossy().into_owned())
        }
        fn prepare_agy(&self, home: &str, residence: &str) -> Result<(), SessionError> {
            launch::prepare_dirs(std::path::Path::new(home), std::path::Path::new(residence))
                .map_err(SessionError::Setup)
        }
        fn prepare_codex_home(
            &self,
            _: crate::interface::session::CodexModels<'_>,
        ) -> Result<String, SessionError> {
            unreachable!()
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let mut spec = spec(new_start());
    spec.cwd = dir.path().to_string_lossy().into_owned();
    let ProviderSpec::Agy(agy) = &mut spec.provider else {
        unreachable!()
    };
    agy.home.private = dir.path().join("agy-home").to_string_lossy().into_owned();
    std::fs::write(dir.path().join("AGENTS.md"), "an earlier launch's rules").unwrap();
    let launched = AgyCli
        .open(&StandIn(dir.path().to_path_buf()), spec)
        .unwrap();
    assert_eq!(launched.facts.provider, AGY_PROVIDER);
    assert_eq!(launched.facts.backend_session_id, None, "init names it");
    assert!(!dir.path().join("AGENTS.md").exists());
    assert!(dir.path().join(".agents/agents/cairn-session.md").exists());
    assert!(dir.path().join(".agents/mcp_config.json").exists());
    assert!(dir.path().join(".git/HEAD").exists());
    assert!(dir.path().join("agy-home").is_dir());

    let mut control = launched.control;
    control
        .open_turn(
            &MessageContent::text("run the probe"),
            InputAuthor::Operator,
        )
        .unwrap();
    let mut reader = EventReader::new(launched.events).unwrap();
    let mut events = Vec::new();
    let end = reader.read(
        std::time::Instant::now() + std::time::Duration::from_secs(20),
        |event| {
            events.push(event);
            std::ops::ControlFlow::Continue(())
        },
    );
    assert_eq!(end, ReadEnd::Closed);
    let ends = turn_ends(&events);
    assert_eq!(ends.len(), 1, "{events:?}");
    assert_eq!(ends[0].0, TurnStatus::Completed);
    assert!(reader.agy_mapper().unwrap().usage_baseline().is_some());
    let sent = std::fs::read_to_string(dir.path().join("sent.jsonl")).unwrap();
    assert!(sent.contains("run the probe"));
}
