//! Readings of real agy 1.5.21 transcripts (`tests/fixtures/agy_stream/`),
//! recorded on the operator's Mac (Darwin arm64) on 2026-12-01 with Neon low.
//! Only the scratch directory prefix was rewritten to `/tmp/agy-phase1`; every
//! other byte is what the CLI printed. Each fixture's source:
//!
//! - `multi_turn`: two user messages on one stream-json process.
//! - `sigint_interrupted`: SIGINT right after the user input step.
//! - `control_request_unsupported`: a stdin `control_request` interrupt.
//! - `mcp_soft_denied`: an MCP call with no allow rule, default permissions.
//! - `cairn_run`: a real Cairn `run` call under the seven denies and the
//!   scoped Cairn allow.
//! - `resume`: a new process resuming `multi_turn`'s conversation by id.
//! - `resumed_marker_turn`: the first turn of a resumed seven-deny process.
//! - `print_timeout_late_error`: a real Cairn write turn and run turn under
//!   `--print-timeout 22s`, whose results arrived as SUCCESS/print_timeout,
//!   with the run's ERROR arriving after its result.
//! - `native_denies_resumed`: native `ls`, write, and read attempts refused by
//!   the deny rules in a resumed process.
//! - `usage_command`: `agy -p /usage`.

use serde_json::json;

use super::*;

mod fixture {
    #![allow(non_upper_case_globals)]
    macro_rules! fixture {
        ($name:ident) => {
            pub const $name: &str = include_str!(concat!(
                "../../tests/fixtures/agy_stream/",
                stringify!($name),
                ".jsonl"
            ));
        };
    }
    fixture!(multi_turn);
    fixture!(sigint_interrupted);
    fixture!(control_request_unsupported);
    fixture!(mcp_soft_denied);
    fixture!(cairn_run);
    fixture!(resume);
    fixture!(resumed_marker_turn);
    fixture!(print_timeout_late_error);
    fixture!(native_denies_resumed);
    fixture!(usage_command);
}

/// The servers a Cairn session attaches.
const SERVERS: &[&str] = &["cairn"];

fn tracker_in(conversation_id: impl Into<String>) -> TurnTracker {
    TurnTracker::in_conversation(conversation_id, SERVERS)
}

fn servers() -> Vec<String> {
    SERVERS.iter().map(|name| name.to_string()).collect()
}

fn events(fixture: &str) -> Vec<AgyEvent> {
    fixture
        .lines()
        .map(|line| parse_event(line).unwrap_or_else(|error| panic!("{error}: {line}")))
        .collect()
}

fn results(events: &[AgyEvent]) -> Vec<&AgyResult> {
    events
        .iter()
        .filter_map(|event| match event {
            AgyEvent::Result(result) => Some(result),
            _ => None,
        })
        .collect()
}

/// Feed a fresh tracker until its turn settles; the outcome and how many
/// events it took.
fn run_turn(tracker: &mut TurnTracker, events: &[AgyEvent]) -> (TurnOutcome, usize) {
    for (index, event) in events.iter().enumerate() {
        if let Observation::Settled(outcome) = tracker.observe(event) {
            return (outcome, index + 1);
        }
    }
    panic!("no result settled the turn");
}

fn usage(input: u64, output: u64, thinking: u64, cache: u64, total: u64) -> AgyUsage {
    AgyUsage {
        input_tokens: Some(input),
        output_tokens: Some(output),
        thinking_tokens: Some(thinking),
        cache_read_tokens: Some(cache),
        total_tokens: Some(total),
    }
}

#[test]
fn every_recorded_line_parses_and_none_is_unknown() {
    for fixture in [
        fixture::multi_turn,
        fixture::sigint_interrupted,
        fixture::control_request_unsupported,
        fixture::mcp_soft_denied,
        fixture::cairn_run,
        fixture::resume,
        fixture::resumed_marker_turn,
        fixture::print_timeout_late_error,
        fixture::native_denies_resumed,
        fixture::usage_command,
    ] {
        for event in events(fixture) {
            assert!(
                !matches!(event, AgyEvent::Unknown { .. }),
                "unrecognized recorded event: {event:?}"
            );
        }
    }
}

#[test]
fn init_reports_conversation_model_and_review_mode() {
    let AgyEvent::Init(init) = &events(fixture::multi_turn)[0] else {
        panic!("first line is init");
    };
    assert_eq!(init.conversation_id, "b6968fdd-1257-49c0-aabc-db143af37c31");
    assert_eq!(init.model.as_deref(), Some("gemini-4-neon-low"));
    assert!(init.is_review_mode());
    assert!(init.tools.iter().any(|tool| tool == MCP_CALL_TOOL));
    // The native inventory is still declared under deny rules: permissions
    // refuse tools, they do not remove them.
    assert!(init.tools.iter().any(|tool| tool == "run_command"));
}

#[test]
fn two_turns_on_one_process_each_complete_with_their_own_usage() {
    let events = events(fixture::multi_turn);
    let mut usage_state = CumulativeUsage::fresh();
    let mut tracker = TurnTracker::new(SERVERS);
    let (first, used) = run_turn(&mut tracker, &events);
    assert_eq!(
        first,
        TurnOutcome::Completed {
            response: "apple\n".to_string(),
            native_denials: vec![],
        }
    );
    assert!(!first.retires_process());
    let results = results(&events);
    assert_eq!(
        usage_state.settle(results[0].usage.as_ref()),
        UsageDelta::Known(usage(10990, 26, 24, 0, 11016))
    );

    let conversation = tracker.conversation_id().unwrap().to_string();
    let mut second_tracker = tracker_in(conversation);
    let (second, _) = run_turn(&mut second_tracker, &events[used..]);
    assert!(matches!(second, TurnOutcome::Completed { ref response, .. } if response == "apple\n"));
    // The second result is cumulative (13161 input); the turn's own share is
    // exactly its one model call's counters.
    let UsageDelta::Known(turn) = usage_state.settle(results[1].usage.as_ref()) else {
        panic!("second turn usage known");
    };
    assert_eq!(turn, usage(2171, 37, 35, 8933, 2208));
    let neutral = neutral_usage(&turn);
    assert_eq!(neutral.prompt_tokens, Some(2171 + 8933));
    assert_eq!(neutral.completion_tokens, Some(37));
    assert_eq!(neutral.reasoning_tokens, Some(35));
    assert_eq!(neutral.total_tokens, Some(2171 + 8933 + 37));
    assert_eq!(
        neutral.prompt_tokens_details,
        Some(json!({"cached_tokens": 8933}))
    );
}

/// The prior turn's result, delayed or repeated after the next message was
/// sent, must not settle the next turn.
#[test]
fn an_earlier_turns_result_cannot_settle_the_next_turn() {
    let events = events(fixture::multi_turn);
    let mut first = TurnTracker::new(SERVERS);
    let (_, used) = run_turn(&mut first, &events);
    let first_result = &events[used - 1];
    let first_step = &events[2];

    let mut second = first.next_turn();
    assert_eq!(second.observe(first_result), Observation::Stale);
    assert_eq!(second.observe(first_step), Observation::Stale);
    assert!(!second.is_settled());
    let (outcome, rest) = run_turn(&mut second, &events[used..]);
    assert!(
        matches!(outcome, TurnOutcome::Completed { ref response, .. } if response == "apple\n")
    );
    assert_eq!(used + rest, events.len());
    // And once more for a third turn: the second's result is stale too.
    let mut third = second.next_turn();
    assert_eq!(third.observe(&events[events.len() - 1]), Observation::Stale);
}

/// A delayed copy of the previous turn's success with its count stripped,
/// arriving after the next turn's own message started, must not complete it.
#[test]
fn an_uncounted_success_after_the_next_message_started_is_not_success() {
    let events = events(fixture::multi_turn);
    let mut first = TurnTracker::new(SERVERS);
    let (_, used) = run_turn(&mut first, &events);
    let AgyEvent::Result(mut stale) = events[used - 1].clone() else {
        panic!("turn 1 result");
    };
    stale.num_turns = None;
    let mut second = first.next_turn();
    // Turn 2's own user_input step.
    assert_eq!(second.observe(&events[used]), Observation::Progress);
    assert_eq!(
        second.observe(&AgyEvent::Result(stale)),
        Observation::Settled(TurnOutcome::Failed(TurnFailure::UncorrelatedResult))
    );
}

/// A counted success before this turn's message started is not this turn's.
#[test]
fn a_success_before_the_turns_message_started_is_not_this_turns() {
    let mut tracker = tracker_in("c").next_turn();
    let settled = tracker.observe(
        &parse_event(r#"{"event":"result","result":{"conversation_id":"c","status":"SUCCESS","response":"old","num_turns":1}}"#)
            .unwrap(),
    );
    assert_eq!(
        settled,
        Observation::Settled(TurnOutcome::Failed(TurnFailure::NoTurnStarted))
    );
}

#[test]
fn a_resumed_process_continues_the_cumulative_count() {
    // The baseline persisted after `multi_turn`'s second turn.
    let mut usage_state = CumulativeUsage::resumed(Some(usage(13161, 63, 59, 8933, 13224)));
    let events = events(fixture::resume);
    let mut tracker = tracker_in("b6968fdd-1257-49c0-aabc-db143af37c31");
    let (outcome, _) = run_turn(&mut tracker, &events);
    assert!(
        matches!(outcome, TurnOutcome::Completed { ref response, .. } if response == "apple\n")
    );
    assert_eq!(
        usage_state.settle(results(&events)[0].usage.as_ref()),
        UsageDelta::Known(usage(2309, 34, 32, 9055, 2343))
    );
}

#[test]
fn a_resumed_conversation_without_a_baseline_has_one_unknown_turn() {
    let mut usage_state = CumulativeUsage::resumed(None);
    let first = usage(15470, 97, 91, 17988, 15567);
    assert_eq!(
        usage_state.settle(Some(&first)),
        UsageDelta::Unknown(UnknownUsage::MissingBaseline)
    );
    assert_eq!(usage_state.baseline(), Some(first));
    assert_eq!(
        usage_state.settle(Some(&usage(15570, 100, 92, 18000, 15670))),
        UsageDelta::Known(usage(100, 3, 1, 12, 103))
    );
}

#[test]
fn interrupted_zeros_are_unknown_and_keep_the_baseline() {
    let before = usage(13161, 63, 59, 8933, 13224);
    let mut usage_state = CumulativeUsage::resumed(Some(before));
    let interrupted = results(&events(fixture::sigint_interrupted))[0].usage;
    assert_eq!(
        usage_state.settle(interrupted.as_ref()),
        UsageDelta::Unknown(UnknownUsage::InterruptedZeros)
    );
    assert_eq!(usage_state.baseline(), Some(before));
    // The resumed conversation keeps counting from the old figure.
    assert_eq!(
        usage_state.settle(Some(&usage(15470, 97, 91, 17988, 15567))),
        UsageDelta::Known(usage(2309, 34, 32, 9055, 2343))
    );
}

#[test]
fn a_result_without_usage_makes_the_next_one_a_new_baseline() {
    let mut usage_state = CumulativeUsage::resumed(Some(usage(100, 10, 5, 50, 110)));
    assert_eq!(
        usage_state.settle(None),
        UsageDelta::Unknown(UnknownUsage::MissingCounters)
    );
    // 180 covers two turns, so it is learned, never charged to one.
    let two_turns = usage(180, 20, 9, 70, 200);
    assert_eq!(
        usage_state.settle(Some(&two_turns)),
        UsageDelta::Unknown(UnknownUsage::MissingBaseline)
    );
    assert_eq!(
        usage_state.settle(Some(&usage(200, 25, 10, 80, 225))),
        UsageDelta::Known(usage(20, 5, 1, 10, 25))
    );
}

#[test]
fn a_decrease_that_is_not_all_zeros_rebases() {
    let mut usage_state = CumulativeUsage::resumed(Some(usage(100, 10, 5, 50, 110)));
    assert!(matches!(
        usage_state.settle(Some(&usage(40, 12, 6, 50, 52))),
        UsageDelta::Unknown(UnknownUsage::Decreased {
            field: "input_tokens",
            ..
        })
    ));
    assert_eq!(
        usage_state.settle(Some(&usage(60, 15, 7, 55, 75))),
        UsageDelta::Known(usage(20, 3, 1, 5, 23))
    );
}

#[test]
fn a_missing_counter_is_unknown_for_that_counter_only() {
    let mut usage_state = CumulativeUsage::resumed(Some(usage(100, 10, 5, 50, 110)));
    let current = AgyUsage {
        thinking_tokens: None,
        ..usage(150, 20, 0, 60, 170)
    };
    let UsageDelta::Known(turn) = usage_state.settle(Some(&current)) else {
        panic!("known");
    };
    assert_eq!(turn.thinking_tokens, None);
    assert_eq!(turn.input_tokens, Some(50));
    // The gap is remembered: the next thinking figure covers two turns, so
    // it is learned, not charged; the other counters go on.
    assert_eq!(usage_state.baseline().unwrap().thinking_tokens, None);
    let UsageDelta::Known(next) = usage_state.settle(Some(&usage(170, 25, 9, 65, 195))) else {
        panic!("known");
    };
    assert_eq!(next.thinking_tokens, None);
    assert_eq!(next.input_tokens, Some(20));
    let UsageDelta::Known(after) = usage_state.settle(Some(&usage(180, 26, 10, 70, 206))) else {
        panic!("known");
    };
    assert_eq!(after.thinking_tokens, Some(1));
}

#[test]
fn sigint_is_a_cancellation_that_retires_the_process() {
    let events = events(fixture::sigint_interrupted);
    let (outcome, _) = run_turn(&mut TurnTracker::new(SERVERS), &events);
    assert_eq!(outcome, TurnOutcome::Cancelled);
    assert!(outcome.retires_process());
}

#[test]
fn an_unsupported_control_request_is_a_provider_failure() {
    let (outcome, _) = run_turn(
        &mut TurnTracker::new(SERVERS),
        &events(fixture::control_request_unsupported),
    );
    let TurnOutcome::Failed(TurnFailure::Provider {
        message,
        finished_reason,
    }) = outcome
    else {
        panic!("provider failure");
    };
    assert!(message.contains("control_request"), "{message}");
    assert_eq!(finished_reason.as_deref(), Some("error"));
}

#[test]
fn a_soft_denied_mcp_call_fails_the_turn_despite_success() {
    let events = events(fixture::mcp_soft_denied);
    assert_eq!(results(&events)[0].status, ResultStatus::Success);
    let (outcome, _) = run_turn(&mut TurnTracker::new(SERVERS), &events);
    assert!(
        matches!(outcome, TurnOutcome::Failed(TurnFailure::McpDenied { ref denied_actions })
            if denied_actions[0].action == "mcp"),
        "{outcome:?}"
    );
}

#[test]
fn a_real_cairn_run_completes_and_reads_as_a_cairn_tool() {
    let events = events(fixture::cairn_run);
    let tool_steps: Vec<&StepUpdate> = events
        .iter()
        .filter_map(|event| match event {
            AgyEvent::StepUpdate(step) if step.step_type == StepType::Tool => Some(step),
            _ => None,
        })
        .collect();
    assert_eq!(tool_steps.len(), 2, "ACTIVE then DONE");
    let servers = servers();
    let call = tool_steps[0].mcp_call(&servers).unwrap();
    assert_eq!(call.qualified_name(), "mcp__cairn__run");
    assert_eq!(call.arguments["executor"]["name"], "local");
    let output = tool_steps[1]
        .tool_info
        .as_ref()
        .unwrap()
        .output_text()
        .unwrap();
    assert!(output.contains("AGY_REAL_TERMINAL_RUN_7967"));

    let text: String = events
        .iter()
        .filter_map(|event| match event {
            AgyEvent::StepUpdate(step) => step.text_delta.clone(),
            _ => None,
        })
        .collect();
    let (outcome, _) = run_turn(&mut TurnTracker::new(SERVERS), &events);
    let TurnOutcome::Completed { response, .. } = outcome else {
        panic!("completed");
    };
    // The streamed deltas are the response: the result repeats them, so a
    // reader must not record both.
    assert_eq!(text, response);
}

#[test]
fn the_context_estimate_is_the_latest_model_call_not_the_cumulative_result() {
    let events = events(fixture::cairn_run);
    let estimates: Vec<u64> = events
        .iter()
        .filter_map(|event| match event {
            AgyEvent::StepUpdate(step) => last_model_call_estimate(step),
            _ => None,
        })
        .collect();
    assert_eq!(estimates, [11358, 11606]);
    let cumulative = results(&events)[0].usage.unwrap();
    let summed = cumulative.input_tokens.unwrap()
        + cumulative.cache_read_tokens.unwrap()
        + cumulative.output_tokens.unwrap();
    assert_eq!(summed, 22964, "the result sums both calls");

    let resumed: Vec<u64> =
        super::event::parse_event(fixture::resumed_marker_turn.lines().nth(5).unwrap())
            .ok()
            .and_then(|event| match event {
                AgyEvent::StepUpdate(step) => last_model_call_estimate(&step),
                _ => None,
            })
            .into_iter()
            .collect();
    assert_eq!(resumed, [13672]);
}

/// Rows from the measured real Cairn read turn (steps 3 and 5), which were
/// not kept as a whole fixture because the read's output carried live
/// operator notices.
#[test]
fn recorded_read_turn_rows_estimate_as_measured() {
    for (row, expected) in [
        (
            json!({"conversation_id":"e478659e-359a-4f8e-8898-821ddc4bc716","step_index":3,"state":"DONE","step_type":"agent_response","duration_seconds":8.654872,"usage":{"input_tokens":2294,"output_tokens":214,"thinking_tokens":161,"cache_read_tokens":9074,"total_tokens":2508}}),
            11582,
        ),
        (
            json!({"conversation_id":"e478659e-359a-4f8e-8898-821ddc4bc716","step_index":5,"state":"DONE","step_type":"agent_response","text_delta":"\n","duration_seconds":4.994535,"usage":{"input_tokens":2712,"output_tokens":38,"thinking_tokens":33,"cache_read_tokens":9319,"total_tokens":2750}}),
            12069,
        ),
    ] {
        let line = json!({"event": "step_update", "step_update": row}).to_string();
        let AgyEvent::StepUpdate(step) = parse_event(&line).unwrap() else {
            panic!("step");
        };
        assert_eq!(last_model_call_estimate(&step), Some(expected));
    }
}

#[test]
fn only_a_finished_model_response_with_every_counter_estimates() {
    let step = |state: &str, step_type: &str, usage: serde_json::Value| {
        let line = json!({"event":"step_update","step_update":{
            "conversation_id":"c","step_index":1,"state":state,"step_type":step_type,"usage":usage}})
        .to_string();
        let AgyEvent::StepUpdate(step) = parse_event(&line).unwrap() else {
            panic!("step");
        };
        last_model_call_estimate(&step)
    };
    let full =
        json!({"input_tokens":116,"output_tokens":7,"thinking_tokens":0,"cache_read_tokens":0});
    assert_eq!(step("DONE", "checkpoint", full.clone()), None);
    assert_eq!(step("DONE", "tool", full.clone()), None);
    assert_eq!(step("ACTIVE", "agent_response", full.clone()), None);
    assert_eq!(
        step(
            "DONE",
            "agent_response",
            json!({"input_tokens":116,"output_tokens":7})
        ),
        None
    );
    assert_eq!(step("DONE", "agent_response", full), Some(123));
}

#[test]
fn a_print_timeout_success_fails_and_late_events_stay_with_it() {
    let events = events(fixture::print_timeout_late_error);
    let conversation = "e478659e-359a-4f8e-8898-821ddc4bc716";
    let mut write_turn = tracker_in(conversation);
    let (outcome, used) = run_turn(&mut write_turn, &events);
    assert!(
        matches!(outcome, TurnOutcome::Failed(TurnFailure::PrintTimeout { ref partial_response, .. })
            if partial_response.is_empty()),
        "{outcome:?}"
    );
    assert!(outcome.retires_process());

    // Everything after it, including the next nominal result and the run
    // tool's ERROR, arrives after the judgement. None of it may start or
    // settle another turn on that process.
    let late_error = events
        .iter()
        .position(|event| {
            matches!(event, AgyEvent::StepUpdate(step)
                if step.step_index == 33 && step.state == StepState::Error)
        })
        .unwrap();
    for event in &events[used..=late_error] {
        assert_eq!(write_turn.observe(event), Observation::Late, "{event:?}");
    }
}

#[test]
fn a_print_timeout_with_a_tool_running_names_the_tool() {
    let events = events(fixture::print_timeout_late_error);
    let first_result = events
        .iter()
        .position(|event| matches!(event, AgyEvent::Result(_)))
        .unwrap();
    let mut run_turn_tracker = tracker_in("e478659e-359a-4f8e-8898-821ddc4bc716");
    let (outcome, _) = run_turn(&mut run_turn_tracker, &events[first_result + 1..]);
    let TurnOutcome::Failed(TurnFailure::PrintTimeout {
        partial_response,
        outstanding_tools,
    }) = outcome
    else {
        panic!("print timeout: {outcome:?}");
    };
    // The response is the write turn's acknowledgement, not this turn's.
    assert!(partial_response.contains("AGY_REAL_MCP_WRITE_7967"));
    assert_eq!(outstanding_tools, ["mcp__cairn__run"]);
}

#[test]
fn native_deny_refusals_are_recorded_on_completed_turns() {
    let events = events(fixture::native_denies_resumed);
    let mut denials = Vec::new();
    let mut rest = &events[..];
    while !rest.is_empty() {
        let mut tracker = tracker_in("e478659e-359a-4f8e-8898-821ddc4bc716");
        let (outcome, used) = run_turn(&mut tracker, rest);
        let TurnOutcome::Completed {
            response,
            native_denials,
        } = outcome
        else {
            panic!("completed: {outcome:?}");
        };
        assert_eq!(response, "DENIED\n");
        denials.extend(native_denials.into_iter().map(|denial| denial.tool));
        rest = &rest[used..];
    }
    assert_eq!(denials, ["run_command", "write_file", "read_file"]);
}

/// The direct shape, recorded on the same agy 1.5.21 under Cairn's launch
/// (2026-12-01, a real Cairn read): the tool is named `mcp_cairn_read` and
/// its parameters are the call's arguments.
#[test]
fn a_direct_mcp_tool_name_reads_as_the_cairn_tool() {
    let active = r#"{"event":"step_update","step_update":{"conversation_id":"95b634a9-a389-473d-9c3f-965aeda30ab9","step_index":2,"state":"ACTIVE","step_type":"tool","tool_name":"mcp_cairn_read","tool_info":{"name":"mcp_cairn_read","parameters":{"paths":["cairn:~/todos"]}}}}"#;
    let AgyEvent::StepUpdate(step) = parse_event(active).unwrap() else {
        panic!("step");
    };
    let servers = servers();
    let call = step.mcp_call(&servers).unwrap();
    assert_eq!(call.qualified_name(), "mcp__cairn__read");
    assert_eq!(call.arguments, &json!({"paths": ["cairn:~/todos"]}));
    // Without the attached servers the name is not provably an MCP call.
    assert_eq!(step.mcp_call(&[]), None);
    assert_eq!(
        step.transcript_tool_name(&[]).as_deref(),
        Some("mcp_cairn_read")
    );
}

#[test]
fn a_direct_name_resolves_against_the_longest_attached_server() {
    let info = ToolInfo {
        name: "mcp_team_deck_read_cards".to_string(),
        parameters: json!({"n": 1}),
        output: None,
        error: None,
    };
    let servers = vec!["team".to_string(), "team_deck".to_string()];
    let call = info.mcp_call(&servers).unwrap();
    assert_eq!((call.server, call.tool), ("team_deck", "read_cards"));
    let unrelated = ToolInfo {
        name: "mcp_cairnish_read".to_string(),
        ..info.clone()
    };
    assert_eq!(unrelated.mcp_call(&["cairn".to_string()]), None);
}

#[test]
fn a_direct_cairn_call_that_times_out_fails_the_turn() {
    let mut tracker = tracker_in("c");
    for line in [
        json!({"event":"step_update","step_update":{"conversation_id":"c","step_index":1,"state":"ACTIVE","step_type":"tool","tool_name":"mcp_cairn_run","tool_info":{"name":"mcp_cairn_run","parameters":{"commands":[]}}}}),
        json!({"event":"step_update","step_update":{"conversation_id":"c","step_index":1,"state":"ERROR","step_type":"tool","tool_name":"mcp_cairn_run","tool_info":{"name":"mcp_cairn_run","parameters":{"commands":[]},"error":{"type":"TOOL_ERROR","message":"MCP tool call to server \"cairn\" timed out after 180s: context deadline exceeded"}}}}),
    ] {
        assert_eq!(
            tracker.observe(&parse_event(&line.to_string()).unwrap()),
            Observation::Progress
        );
    }
    let settled = tracker.observe(
        &parse_event(r#"{"event":"result","result":{"conversation_id":"c","status":"SUCCESS","response":"ok"}}"#)
            .unwrap(),
    );
    assert!(
        matches!(settled, Observation::Settled(TurnOutcome::Failed(TurnFailure::CairnToolFailed(ref failure)))
            if failure.tool == "mcp__cairn__run"),
        "{settled:?}"
    );
}

#[test]
fn a_cairn_tool_timeout_fails_an_otherwise_natural_turn() {
    let mut tracker = tracker_in("c");
    let lines = [
        json!({"event":"step_update","step_update":{"conversation_id":"c","step_index":1,"state":"ACTIVE","step_type":"tool","tool_name":"call_mcp_tool","tool_info":{"name":"call_mcp_tool","parameters":{"Arguments":{},"ServerName":"cairn","ToolName":"run"}}}}),
        json!({"event":"step_update","step_update":{"conversation_id":"c","step_index":1,"state":"ERROR","step_type":"tool","tool_name":"call_mcp_tool","tool_info":{"name":"call_mcp_tool","parameters":{"Arguments":{},"ServerName":"cairn","ToolName":"run"},"error":{"type":"TOOL_ERROR","message":"MCP tool call to server \"cairn\" timed out after 20s: context deadline exceeded"}}}}),
        json!({"event":"result","result":{"conversation_id":"c","status":"SUCCESS","response":"done"}}),
    ];
    let mut last = Observation::Progress;
    for line in lines {
        last = tracker.observe(&parse_event(&line.to_string()).unwrap());
    }
    let Observation::Settled(TurnOutcome::Failed(TurnFailure::CairnToolFailed(failure))) = last
    else {
        panic!("cairn tool failure: {last:?}");
    };
    assert_eq!(failure.kind, CairnToolFailureKind::TimedOut);
    assert_eq!(failure.tool, "mcp__cairn__run");
}

#[test]
fn an_ordinary_cairn_tool_error_is_the_tools_answer() {
    let mut tracker = tracker_in("c");
    for line in [
        json!({"event":"step_update","step_update":{"conversation_id":"c","step_index":0,"state":"DONE","step_type":"user_input"}}),
        json!({"event":"step_update","step_update":{"conversation_id":"c","step_index":1,"state":"ERROR","step_type":"tool","tool_info":{"name":"call_mcp_tool","parameters":{"ServerName":"cairn","ToolName":"read"},"error":{"message":"no such file"}}}}),
    ] {
        tracker.observe(&parse_event(&line.to_string()).unwrap());
    }
    let settled = tracker.observe(
        &parse_event(r#"{"event":"result","result":{"conversation_id":"c","status":"SUCCESS","response":"ok","num_turns":1}}"#)
            .unwrap(),
    );
    assert!(matches!(
        settled,
        Observation::Settled(TurnOutcome::Completed { .. })
    ));
}

#[test]
fn no_success_without_a_matching_natural_result() {
    let settle = |tracker: &mut TurnTracker, result: serde_json::Value| {
        let line = json!({"event": "result", "result": result}).to_string();
        match tracker.observe(&parse_event(&line).unwrap()) {
            Observation::Settled(outcome) => outcome,
            other => panic!("settled: {other:?}"),
        }
    };
    // Another conversation's result.
    let outcome = settle(
        &mut tracker_in("mine"),
        json!({"conversation_id":"theirs","status":"SUCCESS","response":"x"}),
    );
    assert!(matches!(
        outcome,
        TurnOutcome::Failed(TurnFailure::ForeignConversation { .. })
    ));
    // A result before any init named the conversation.
    let outcome = settle(
        &mut TurnTracker::new(SERVERS),
        json!({"conversation_id":"","status":"SUCCESS","response":"x"}),
    );
    assert!(matches!(
        outcome,
        TurnOutcome::Failed(TurnFailure::ForeignConversation { .. })
    ));
    // Signed out, agy fails before opening the conversation it resumes: its
    // error names none, and is this turn's failure with a refusal to read
    // (the result's error as 1.5.21 printed it on the operator's Mac; the
    // "authentication required" advice went to stderr).
    let outcome = settle(
        &mut tracker_in("mine"),
        json!({"conversation_id":"","status":"ERROR","response":"","finished_reason":"error","error":"authentication failed or timed out"}),
    );
    let TurnOutcome::Failed(failure) = outcome else {
        panic!("a signed-out result fails the turn");
    };
    assert_eq!(
        failure.refusal(),
        Some(super::ProviderRefusal::AuthenticationRequired)
    );
    // An unknown finish reason on SUCCESS.
    let outcome = settle(
        &mut tracker_in("c"),
        json!({"conversation_id":"c","status":"SUCCESS","response":"x","finished_reason":"max_turns"}),
    );
    assert_eq!(
        outcome,
        TurnOutcome::Failed(TurnFailure::UnexpectedFinish("max_turns".to_string()))
    );
    // An unknown status.
    let outcome = settle(
        &mut tracker_in("c"),
        json!({"conversation_id":"c","status":"QUEUED","response":"x"}),
    );
    assert_eq!(
        outcome,
        TurnOutcome::Failed(TurnFailure::UnknownStatus("QUEUED".to_string()))
    );
    // A tool still running at a natural result.
    let mut tracker = tracker_in("c");
    tracker.observe(
        &parse_event(r#"{"event":"step_update","step_update":{"conversation_id":"c","step_index":4,"state":"ACTIVE","step_type":"tool","tool_name":"search_web"}}"#)
            .unwrap(),
    );
    let outcome = settle(
        &mut tracker,
        json!({"conversation_id":"c","status":"SUCCESS","response":"x"}),
    );
    assert_eq!(
        outcome,
        TurnOutcome::Failed(TurnFailure::ToolsOutstanding {
            tools: vec!["search_web".to_string()]
        })
    );
}

#[test]
fn the_stream_ending_without_a_result_is_never_success() {
    let events = events(fixture::multi_turn);
    let mut tracker = TurnTracker::new(SERVERS);
    for event in &events[..3] {
        tracker.observe(event);
    }
    assert_eq!(
        tracker.end_of_stream(),
        Some(TurnOutcome::Failed(TurnFailure::NoResult {
            saw_progress: true
        }))
    );
    assert_eq!(tracker.end_of_stream(), None, "judged once");
    assert_eq!(
        TurnTracker::new(SERVERS).end_of_stream(),
        Some(TurnOutcome::Failed(TurnFailure::NoResult {
            saw_progress: false
        }))
    );
}

#[test]
fn a_step_from_another_conversation_is_foreign() {
    let mut tracker = tracker_in("b6968fdd-1257-49c0-aabc-db143af37c31");
    let other = events(fixture::cairn_run);
    assert!(matches!(
        tracker.observe(&other[0]),
        Observation::Foreign { .. }
    ));
    assert!(matches!(
        tracker.observe(&other[1]),
        Observation::Foreign { .. }
    ));
}

#[test]
fn malformed_and_truncated_lines_are_errors_and_new_kinds_are_kept() {
    assert!(parse_event("").is_err());
    assert!(parse_event(r#"{"event":"result","result":{"conversation_id":"c","sta"#).is_err());
    assert!(parse_event(r#"{"result":{}}"#).is_err());
    assert!(parse_event(r#"{"event":"result"}"#).is_err());
    assert!(parse_event(r#"{"event":"step_update","step_update":{"step_index":1}}"#).is_err());
    let AgyEvent::Unknown { event, raw } =
        parse_event(r#"{"event":"heartbeat","heartbeat":{"n":1}}"#).unwrap()
    else {
        panic!("unknown kept");
    };
    assert_eq!(event, "heartbeat");
    assert_eq!(raw["heartbeat"]["n"], 1);
    assert_eq!(
        TurnTracker::new(SERVERS).observe(&AgyEvent::Unknown { event, raw }),
        Observation::Unrelated
    );
}

#[test]
fn usage_command_reports_quota_windows_and_belongs_to_no_turn() {
    let events = events(fixture::usage_command);
    let AgyEvent::CommandResult(command) = &events[0] else {
        panic!("command result first");
    };
    let buckets = command.quota_buckets();
    assert_eq!(buckets.len(), 4);
    assert_eq!(buckets[0].group, "Gemini Models");
    assert_eq!(buckets[0].id, "gemini-weekly");
    assert_eq!(buckets[0].remaining_fraction, Some(0.8870569467544556));
    assert_eq!(
        buckets[0].reset_time.as_deref(),
        Some("2026-12-08T19:53:36Z")
    );
    // An undrawn window's epoch reset is no reset time.
    assert_eq!(buckets[2].reset_time, None);
    assert_eq!(buckets[2].remaining_fraction, Some(1.0));
    // Its closing result names no conversation, so it can settle no turn.
    assert_eq!(results(&events)[0].conversation_id, "");
    let outcome = run_turn(&mut tracker_in("c"), &events[1..]).0;
    assert!(matches!(
        outcome,
        TurnOutcome::Failed(TurnFailure::ForeignConversation { .. })
    ));
}

#[test]
fn the_user_message_is_one_newline_terminated_line() {
    let line = user_message("Reply exactly: apple.\nDo not use tools.").unwrap();
    assert!(line.ends_with('\n'));
    assert_eq!(
        line.matches('\n').count(),
        1,
        "the newline inside is escaped"
    );
    let value: serde_json::Value = serde_json::from_str(line.trim_end()).unwrap();
    assert_eq!(
        value,
        json!({"event":"user","message":{"content":"Reply exactly: apple.\nDo not use tools."}})
    );
    assert!(user_message("  \n").is_err());
}
