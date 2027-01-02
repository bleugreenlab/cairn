use super::turn_result::{build_claude_context_snapshot, claude_result_outcome};
use super::watchdog::ClaudeTurnProgressWatchdog;
use crate::agent_process::completion::ClaudeTurnOutcome;
use cairn_models::wire::claude_stream::{parse_event, ClaudeEvent, Usage};
use std::time::{Duration, Instant};
#[test]
fn silent_resumed_turn_expires_at_the_bounded_window() {
    let timeout = Duration::from_secs(10);
    let started = Instant::now();
    let mut watchdog = ClaudeTurnProgressWatchdog::new(timeout);
    watchdog.observe_turn(Some("wait-resolved-turn"), started);

    assert_eq!(
        watchdog.expired(started + timeout - Duration::from_millis(1)),
        None
    );
    assert_eq!(
        watchdog.expired(started + timeout),
        Some("wait-resolved-turn".to_string())
    );
    assert_eq!(watchdog.expired(started + timeout * 2), None);
}
#[test]
fn provider_progress_and_new_turn_reset_the_silence_window() {
    let timeout = Duration::from_secs(10);
    let started = Instant::now();
    let mut watchdog = ClaudeTurnProgressWatchdog::new(timeout);
    watchdog.observe_turn(Some("turn-1"), started);
    watchdog.record_forward_progress(started + Duration::from_secs(8));
    assert_eq!(watchdog.expired(started + Duration::from_secs(12)), None);

    watchdog.observe_turn(Some("turn-2"), started + Duration::from_secs(15));
    assert_eq!(watchdog.expired(started + Duration::from_secs(20)), None);
    assert_eq!(
        watchdog.expired(started + Duration::from_secs(25)),
        Some("turn-2".to_string())
    );
}
#[test]
fn outstanding_tool_call_disarms_provider_silence_detection() {
    let timeout = Duration::from_secs(10);
    let started = Instant::now();
    let mut watchdog = ClaudeTurnProgressWatchdog::new(timeout);
    watchdog.observe_turn(Some("turn-1"), started);
    watchdog.set_pending_tool_count(1);
    assert_eq!(watchdog.expired(started + Duration::from_secs(60)), None);

    watchdog.set_pending_tool_count(0);
    assert_eq!(
        watchdog.expired(started + Duration::from_secs(60)),
        Some("turn-1".to_string())
    );
}
#[test]
fn a_settled_turn_is_never_watched_again() {
    let timeout = Duration::from_secs(10);
    let started = Instant::now();
    let mut watchdog = ClaudeTurnProgressWatchdog::new(timeout);
    watchdog.observe_turn(Some("turn-1"), started);
    watchdog.settle("turn-1", started + Duration::from_secs(1));
    assert!(!watchdog.observe_turn(Some("turn-1"), started + Duration::from_secs(2)));
    assert_eq!(watchdog.expired(started + timeout * 3), None);

    assert!(watchdog.observe_turn(Some("turn-2"), started + timeout * 3));
    assert!(!watchdog.observe_turn(Some("turn-1"), started + timeout * 3));
    assert_eq!(
        watchdog.expired(started + timeout * 4),
        Some("turn-2".to_string())
    );
}

#[test]
fn terminal_api_refusal_is_named_even_when_cli_calls_it_success() {
    let (event, _) = parse_event(
        r#"{"type":"result","subtype":"success","session_id":"session-1","is_error":true,"api_error_status":429,"terminal_reason":"api_error","result":"You've hit your session limit"}"#,
    )
    .unwrap();
    let ClaudeEvent::Result { is_error, data, .. } = event else {
        panic!("fixture must parse as a terminal result");
    };
    assert!(is_error);
    let ClaudeTurnOutcome::Failed { message, .. } = claude_result_outcome(is_error, &data, None)
    else {
        panic!("is_error must override the success subtype in the host report");
    };
    assert!(message.contains("HTTP 429"));
}

#[test]
fn a_failed_result_reports_the_clis_diagnosis_or_a_generic_message() {
    for (text, expected) in [
        (
            Some("API Error: 400 prompt is too long"),
            "The provider returned a terminal error: API Error: 400 prompt is too long.",
        ),
        (Some("  "), "The provider returned a terminal error."),
        (None, "The provider returned a terminal error."),
    ] {
        let ClaudeTurnOutcome::Failed { message, .. } =
            claude_result_outcome(true, &serde_json::json!({}), text)
        else {
            panic!("a failed result fails the turn");
        };
        assert_eq!(message, expected);
    }
}
#[test]
fn build_claude_context_snapshot_reads_5_5_windows_from_the_resolved_model() {
    let usage = Usage {
        input_tokens: 4,
        cache_creation_input_tokens: Some(9_000),
        cache_read_input_tokens: Some(150_000),
        output_tokens: 996,
        output_tokens_details: None,
    };
    for (alias, resolved) in [
        ("sonnet", "claude-sonnet-5-5"),
        ("haiku", "claude-haiku-5-5"),
    ] {
        let state = build_claude_context_snapshot(
            "run-1",
            Some("session"),
            Some(alias.to_string()),
            Some(resolved),
            None,
            &usage,
        );
        assert_eq!(state.context_window, Some(1_000_000), "{alias}");
    }
}
