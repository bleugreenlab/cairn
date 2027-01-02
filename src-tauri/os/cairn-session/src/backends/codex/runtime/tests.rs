use super::items::codex_compaction_event_from_completed_item;
use super::owners::{clear_provider_turn_if_current, CodexReaderOwners};
use super::progress::{notification_label, CodexTurnProgressWatchdog, CodexTurnWatchdogPhase};
use super::reader::codex_context_tokens_from_notification;
use super::turn_end::codex_turn_completion;
use super::watchdog::{
    CodexLeaseSettler, WatchdogWorker, WorkerTick, CODEX_POST_TOOL_SILENCE_TIMEOUT,
    CODEX_TURN_NO_PROGRESS_TIMEOUT,
};
use crate::agent_process::completion::{ProviderInterruption, SessionTurnOutcome};
use crate::agent_process::process::AgentProcessState;
use crate::agent_process::stream::TokenCounts;
use cairn_db::storage::LocalDb;
use cairn_models::interface::session::InterruptCause;
use cairn_models::wire::codex_app_server::{Notification, ProviderTurnStatus};
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use uuid::Uuid;

#[test]
fn reported_window_sizes_results_without_a_catalog_model() {
    use crate::agent_process::process::RunHandle;
    let process_state = AgentProcessState::default();
    process_state
        .processes
        .lock()
        .unwrap()
        .register("r".into(), RunHandle::test_handle(Some("s"), Some("j")));
    for model in [None, Some("not-in-the-catalog".to_string())] {
        let snapshot = codex_context_tokens_from_notification(
            &process_state,
            &json!({"tokenUsage": {
                "last": {"inputTokens": 100, "outputTokens": 10},
                "modelContextWindow": 272_000
            }}),
            "r",
            Some("s".to_string()),
            "codex".to_string(),
            model,
            1,
        )
        .unwrap();
        assert_eq!(snapshot.context_window, Some(272_000));
        let (_, window) = process_state.reported_model_and_window("r");
        assert_eq!(window, Some(272_000));
        assert_eq!(
            cairn_common::delivery::window_share_delivery_bytes(window),
            68_000
        );
    }
}

#[test]
fn reader_completion_keeps_predecessor_and_consumes_provider_identity_once() {
    use crate::agent_process::process::RunHandle;
    let state = AgentProcessState::default();
    let mut handle = RunHandle::test_handle(Some("s"), Some("j"));
    handle.begin_turn("first");
    state.processes.lock().unwrap().register("r".into(), handle);
    let identity = state.capture_process_identity("r").unwrap();
    let mut owners =
        CodexReaderOwners::new(&state, identity, &Mutex::new(Some("p1".to_string())), false);
    assert!(owners.claim_start("p1"));
    assert!(state.begin_turn("r", "second"));
    assert!(
        !owners.claim_start("p1"),
        "a bound start cannot re-enter admission after the successor attaches"
    );
    let first = owners.accept(Some("p1")).unwrap().unwrap();
    assert_eq!(first.turn_id(), "first");
    assert!(!state.is_turn_owner_current(&first));
    assert!(owners.accept(Some("p1")).is_none());
    assert!(!owners.start(&state, "p1"));
    assert!(owners.start(&state, "p2"));
    assert_eq!(
        owners.accept(Some("p2")).unwrap().unwrap().turn_id(),
        "second"
    );
    assert!(owners.accept(Some("unknown")).is_none());
}

#[test]
fn reader_binding_follows_only_authorized_inline_rotations() {
    use crate::agent_process::process::RunHandle;
    let state = AgentProcessState::default();
    let mut handle = RunHandle::test_handle(Some("s"), Some("j"));
    handle.begin_turn("first");
    state.processes.lock().unwrap().register("r".into(), handle);
    let identity = state.capture_process_identity("r").unwrap();
    let mut owners = CodexReaderOwners::new(&state, identity.clone(), &Mutex::new(None), false);
    let original = state.capture_turn_owner("r", "first").unwrap();
    assert!(owners.start(&state, "p1"));
    let second = state.rotate_turn_if_owned(&original, "second").unwrap();
    let third = state.rotate_turn_if_owned(&second, "third").unwrap();
    assert_eq!(owners.peek(Some("p1")).unwrap().unwrap(), third);
    let mut initial = CodexReaderOwners::new(&state, identity, &Mutex::new(None), false);
    let fourth = state.rotate_turn_if_owned(&third, "fourth").unwrap();
    assert_eq!(owners.accept(Some("p1")).unwrap().unwrap(), fourth);
    assert!(owners.accept(Some("p1")).is_none());
    assert!(!owners.claim_start("p1"));
    assert!(state
        .rotate_turn_if_owned(&fourth, "after-terminal")
        .is_none());
    assert!(state.retire_turn_accounting_if_owned(&fourth));
    assert!(initial.peek(None).unwrap().unwrap().accounting_only());
    let accepted_initial = initial.accept(None).unwrap().unwrap();
    assert_eq!(accepted_initial, fourth);
    assert!(accepted_initial.accounting_only());
    assert!(initial.accept(None).is_none());
    state.begin_turn("r", "new-provider");
    assert!(initial.start(&state, "p2"));
    let new_provider = initial.peek(Some("p2")).unwrap().unwrap();
    assert_eq!(new_provider.turn_id(), "new-provider");
    assert!(!new_provider.accounting_only());
    assert_eq!(original.resolve_provider_owner(), fourth);
    assert!(!state.is_turn_owner_current(&fourth));
    assert!(state.is_turn_owner_current(&new_provider));
    assert_eq!(initial.accept(Some("p2")).unwrap().unwrap(), new_provider);
    assert!(initial.accept(Some("p2")).is_none());
}

#[test]
fn reader_terminal_acceptance_prevents_late_inline_rotation() {
    use crate::agent_process::process::RunHandle;
    for named in [false, true] {
        let state = AgentProcessState::default();
        let mut handle = RunHandle::test_handle(Some("s"), Some("j"));
        handle.begin_turn("first");
        state.processes.lock().unwrap().register("r".into(), handle);
        let identity = state.capture_process_identity("r").unwrap();
        let original = state.capture_turn_owner("r", "first").unwrap();
        let mut owners = CodexReaderOwners::new(&state, identity, &Mutex::new(None), false);
        if named {
            assert!(owners.start(&state, "p1"));
        }
        assert!(state.yield_for_host_if_owned(&original));
        let id = named.then_some("p1");
        let accepted = owners.accept(id).unwrap().unwrap();
        assert_eq!(accepted, original);
        assert!(state.rotate_turn_if_owned(&original, "too-late").is_none());
        assert!(state.is_awaiting_host("r", Some("first")));
        assert!(owners.accept(id).is_none());
        assert!(state.transition_to_warm_if_owned(&accepted));
        assert!(state.is_warm("r"));
    }
}

#[test]
fn reader_cannot_bind_a_replacement_registration() {
    use crate::agent_process::process::RunHandle;
    let state = AgentProcessState::default();
    let mut handle = RunHandle::test_handle(Some("s"), Some("j"));
    handle.begin_turn("first");
    state.processes.lock().unwrap().register("r".into(), handle);
    let identity = state.capture_process_identity("r").unwrap();
    let mut owners = CodexReaderOwners::new(&state, identity, &Mutex::new(None), false);
    let mut replacement = RunHandle::test_handle(Some("s"), Some("j"));
    replacement.begin_turn("replacement");
    state
        .processes
        .lock()
        .unwrap()
        .register("r".into(), replacement);
    assert!(!owners.start(&state, "p2"));
    assert!(owners.accept(Some("p2")).is_none());
    assert_eq!(
        state.get_current_turn_id("r").as_deref(),
        Some("replacement")
    );
}

#[test]
fn completion_report_preserves_unknown_status_and_usage_without_host_policy() {
    for ephemeral in [false, true] {
        for (status, expected) in [
            ("completed", SessionTurnOutcome::Completed),
            (
                "interrupted",
                SessionTurnOutcome::Interrupted(ProviderInterruption {
                    provider_turn_id: Some("provider-turn".into()),
                    provider_reason: Some("interrupted".into()),
                    cause: Some(InterruptCause::WatchdogPostTool),
                }),
            ),
            (
                "new_provider_failure",
                SessionTurnOutcome::Failed {
                    status: "new_provider_failure".into(),
                },
            ),
        ] {
            let usage = serde_json::from_value(json!({"input_tokens": 11, "output_tokens": 7, "cache_read_input_tokens": 3, "cache_creation_input_tokens": 2, "output_tokens_details": {"thinking_tokens": 5}})).unwrap();
            let report = codex_turn_completion(
                ProviderTurnStatus::from_wire(status),
                Some(usage),
                ephemeral,
                ProviderInterruption {
                    provider_turn_id: Some("provider-turn".into()),
                    provider_reason: Some(status.into()),
                    cause: Some(InterruptCause::WatchdogPostTool),
                },
            );
            assert_eq!(report.outcome, expected);
            assert_eq!(
                report.usage,
                TokenCounts {
                    input: Some(11),
                    output: Some(7),
                    cache_read: Some(3),
                    cache_create: Some(2),
                    thinking: Some(5)
                }
            );
        }
    }
}
#[tokio::test(flavor = "multi_thread")]
async fn the_worker_keeps_tending_the_run_after_an_expiry() {
    use crate::runs::watchdog_ledger::{
        arm_watchdog, get_watchdog_lease, NewWatchdogLease, WatchdogIdentity, WatchdogLeaseState,
        WatchdogPhase,
    };
    let dir = tempfile::tempdir().unwrap().keep();
    let db = Arc::new(
        LocalDb::open_migrated_for_test(dir.join("worker.db"))
            .await
            .unwrap(),
    );
    db.execute_batch(
        "INSERT INTO sessions (id, chat_id, backend, status, sequence, created_at, updated_at)
               VALUES ('session', 'chat', 'codex', 'open', 1, 1, 1);
             INSERT INTO runs (id, status, session_id, created_at, updated_at, start_mode)
               VALUES ('run', 'live', 'session', 1, 1, 'new');",
    )
    .await
    .unwrap();
    let lease_for = |provider_turn_id: &str, generation: &str| WatchdogIdentity {
        run_id: "run".into(),
        session_id: "session".into(),
        provider_turn_id: provider_turn_id.into(),
        generation: generation.into(),
    };
    let arm = |identity: WatchdogIdentity| {
        let db = db.clone();
        async move {
            assert!(arm_watchdog(
                &db,
                NewWatchdogLease {
                    identity,
                    runner_boot_id: "boot".into(),
                    phase: WatchdogPhase::ProviderProgress,
                    phase_deadline_at: 400,
                    now: 100,
                },
                Uuid::new_v4().to_string(),
            )
            .await
            .unwrap());
        }
    };

    let first = lease_for("provider-1", "generation-1");
    arm(first.clone()).await;
    let state = Mutex::new(CodexTurnProgressWatchdog::new(
        Duration::from_millis(1),
        Duration::from_millis(1),
    ));
    state
        .lock()
        .unwrap()
        .start_turn("provider-1", Instant::now() - Duration::from_secs(1));
    let identity = Mutex::new(Some(first.clone()));
    let mut worker = WatchdogWorker::default();
    let mut recovered = Vec::new();

    assert_eq!(
        worker.tick(&state, &identity, &db, |id, _| recovered.push(id.clone())),
        WorkerTick::Continue
    );
    assert_eq!(recovered, vec![first.clone()]);
    assert_eq!(
        get_watchdog_lease(&db, "run", "session", "provider-1")
            .await
            .unwrap()
            .unwrap()
            .state,
        WatchdogLeaseState::Expired
    );
    assert_eq!(
        worker.tick(&state, &identity, &db, |id, _| recovered.push(id.clone())),
        WorkerTick::Continue
    );
    assert_eq!(recovered.len(), 1);

    let second = lease_for("provider-2", "generation-2");
    arm(second.clone()).await;
    *identity.lock().unwrap() = Some(second);
    {
        let mut guard = state.lock().unwrap();
        guard.general_timeout = Duration::from_secs(3600);
        guard.post_tool_timeout = Duration::from_secs(3600);
        guard.start_turn("provider-2", Instant::now());
        guard.start_tool("write-call".into(), Instant::now());
    }
    assert_eq!(
        worker.tick(&state, &identity, &db, |id, _| recovered.push(id.clone())),
        WorkerTick::Continue
    );
    let lease = get_watchdog_lease(&db, "run", "session", "provider-2")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.state, WatchdogLeaseState::Active);
    assert_eq!(lease.phase, WatchdogPhase::ToolOutstanding);
    assert!(
        lease.last_provider_progress_at > 100,
        "the next turn's progress reaches its lease: {lease:?}"
    );
    assert_eq!(recovered.len(), 1);
}
#[test]
fn context_compaction_event_only_comes_from_completed_item() {
    let started = json!({
        "method": "item/started",
        "params": {
            "item": {
                "id": "compact-1",
                "type": "contextCompaction",
                "previousContextWindow": 200_000
            }
        }
    });
    let completed = json!({
        "method": "item/completed",
        "params": {
            "item": {
                "id": "compact-1",
                "type": "contextCompaction",
                "previousContextWindow": 200_000
            }
        }
    });

    let events: Vec<_> = [&started, &completed]
        .into_iter()
        .filter_map(codex_compaction_event_from_completed_item)
        .collect();

    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event.event_type, "system:compact_boundary");
    assert_eq!(
        event.raw.as_ref().unwrap()["compaction"],
        completed.pointer("/params/item").unwrap().clone()
    );
}
#[test]
fn announced_codex_retry_uses_receipt_deadlines_and_one_episode_cap() {
    let start = Instant::now();
    let mut watchdog = CodexTurnProgressWatchdog::new(
        CODEX_TURN_NO_PROGRESS_TIMEOUT,
        CODEX_POST_TOOL_SILENCE_TIMEOUT,
    );
    let elapsed = |seconds| start + Duration::from_secs(seconds);
    let renew = |watchdog: &mut CodexTurnProgressWatchdog, seconds| {
        let now = elapsed(seconds);
        let retry = watchdog.next_retry(now, 100 + seconds as i64);
        let phase = if watchdog.outstanding_tool_ids.is_empty() {
            CodexTurnWatchdogPhase::ProviderProgress
        } else {
            CodexTurnWatchdogPhase::ToolOutstanding
        };
        watchdog.apply_retry(retry, phase, now);
    };

    watchdog.start_turn("turn", start);
    watchdog.start_tool("tool".into(), elapsed(1));
    renew(&mut watchdog, 2);
    assert!(watchdog.outstanding_tool_ids.contains("tool"));
    assert!(watchdog.complete_tool(Some("tool"), elapsed(3)));
    assert!(watchdog.expired(elapsed(302)).is_none());
    watchdog.observe_notification("warning", elapsed(349));
    assert!(watchdog.expired(elapsed(351)).is_none());
    assert!(watchdog.expired(elapsed(601)).is_none());
    assert!(watchdog.expired(elapsed(602)).is_some());

    watchdog.start_turn("successor", start);
    renew(&mut watchdog, 2);
    for seconds in [500, 1000, 1500, 2000, 2500, 3000, 3500] {
        renew(&mut watchdog, seconds);
    }
    assert_eq!(watchdog.deadline_at(elapsed(3500), 3600), Some(3702));
    assert!(watchdog.expired(elapsed(3601)).is_none());
    assert!(watchdog.expired(elapsed(3602)).is_some());

    watchdog.start_turn("next", start);
    renew(&mut watchdog, 1);
    watchdog.record_forward_progress(elapsed(351));
    assert!(watchdog.retry.is_none());
    assert!(watchdog.expired(elapsed(650)).is_none());
    assert!(watchdog.expired(elapsed(651)).is_some());
}

#[test]
fn turn_progress_watchdog_uses_phase_deadlines_and_fires_once_after_jump() {
    let start = Instant::now();
    let general = Duration::from_secs(10);
    let mut watchdog = CodexTurnProgressWatchdog::new(general, Duration::from_secs(3));
    watchdog.start_turn("turn-1", start);

    assert_eq!(
        watchdog.expired(start + general - Duration::from_millis(1)),
        None
    );
    let expiry = watchdog
        .expired(start + general + Duration::from_secs(20))
        .expect("elapsed jump expires once");
    assert_eq!(expiry.turn_id, "turn-1");
    assert_eq!(expiry.phase, CodexTurnWatchdogPhase::ProviderProgress);
    assert_eq!(watchdog.expired(start + Duration::from_secs(31)), None);
}
#[test]
fn exact_tool_ids_hold_the_watchdog_until_every_tool_completes() {
    let start = Instant::now();
    let mut watchdog =
        CodexTurnProgressWatchdog::new(Duration::from_secs(10), Duration::from_secs(3));
    watchdog.start_turn("turn-1", start);
    watchdog.start_tool("tool-1".to_string(), start);
    watchdog.start_tool("tool-2".to_string(), start);

    assert_eq!(watchdog.expired(start + Duration::from_secs(60)), None);
    assert!(watchdog.complete_tool(Some("tool-1"), start + Duration::from_secs(60)));
    assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::ToolOutstanding);
    assert_eq!(watchdog.expired(start + Duration::from_secs(90)), None);
    assert!(watchdog.complete_tool(Some("tool-2"), start + Duration::from_secs(90)));
    assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::PostToolContinuation);
    assert_eq!(
        watchdog
            .expired(start + Duration::from_secs(93))
            .unwrap()
            .phase,
        CodexTurnWatchdogPhase::PostToolContinuation
    );
}
#[test]
fn unmatched_completion_preserves_known_outstanding_tools() {
    let start = Instant::now();
    let mut watchdog =
        CodexTurnProgressWatchdog::new(Duration::from_secs(10), Duration::from_secs(3));
    watchdog.start_turn("turn-1", start);
    watchdog.start_tool("started-id".to_string(), start);

    assert!(!watchdog.complete_tool(Some("different-id"), start + Duration::from_secs(1)));
    assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::ToolOutstanding);
    assert_eq!(watchdog.expired(start + Duration::from_secs(60)), None);
}
#[test]
fn only_provider_continuation_leaves_post_tool_phase() {
    let start = Instant::now();
    let mut watchdog =
        CodexTurnProgressWatchdog::new(Duration::from_secs(10), Duration::from_secs(3));
    watchdog.start_turn("turn-1", start);
    watchdog.start_tool("tool-1".to_string(), start);
    watchdog.complete_tool(Some("tool-1"), start + Duration::from_secs(1));

    watchdog.record_forward_progress(start + Duration::from_secs(2));
    assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::ProviderProgress);
    assert_eq!(watchdog.expired(start + Duration::from_secs(11)), None);
    assert_eq!(
        watchdog
            .expired(start + Duration::from_secs(12))
            .unwrap()
            .phase,
        CodexTurnWatchdogPhase::ProviderProgress
    );
}
#[test]
fn a_reasoning_item_after_a_completed_read_holds_the_turn_past_the_post_tool_window() {
    let start = Instant::now();
    let general = Duration::from_secs(300);
    let post_tool = CODEX_POST_TOOL_SILENCE_TIMEOUT;
    let mut watchdog = CodexTurnProgressWatchdog::new(general, post_tool);
    watchdog.start_turn("turn-1", start);
    assert_eq!(
        watchdog.start_host_call("read-1", start),
        Some("turn-1".into())
    );
    let read_done = start + Duration::from_secs(1);
    assert!(watchdog.complete_host_call("read-1", "turn-1", read_done));
    assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::PostToolContinuation);

    let reasoning = read_done + Duration::from_secs(3);
    watchdog.record_reasoning_item(true, reasoning);
    assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::ProviderProgress);
    assert_eq!(watchdog.expired(read_done + Duration::from_secs(120)), None);
    assert_eq!(
        watchdog.expired(reasoning + general - Duration::from_millis(1)),
        None
    );
    let expiry = watchdog
        .expired(reasoning + general)
        .expect("a turn reasoning forever still meets the general timeout");
    assert_eq!(expiry.phase, CodexTurnWatchdogPhase::ProviderProgress);
    assert_eq!(expiry.reasoning_items_since_tool, 1);
}

#[test]
fn a_completed_reasoning_item_resets_the_clock() {
    let start = Instant::now();
    let general = Duration::from_secs(300);
    let mut watchdog = CodexTurnProgressWatchdog::new(general, CODEX_POST_TOOL_SILENCE_TIMEOUT);
    watchdog.start_turn("turn-1", start);
    watchdog.start_tool("tool-1".into(), start);
    watchdog.complete_tool(Some("tool-1"), start);
    let finished = start + Duration::from_secs(200);
    watchdog.record_reasoning_item(false, finished);
    assert_eq!(
        watchdog.expired(start + general + Duration::from_secs(1)),
        None
    );
    assert!(watchdog.expired(finished + general).is_some());
    assert_eq!(
        watchdog.reasoning_items_since_tool, 0,
        "only a started item counts as a new one"
    );
}

#[test]
fn silence_after_a_tool_result_still_expires_the_post_tool_window_and_says_why() {
    let start = Instant::now();
    let post_tool = CODEX_POST_TOOL_SILENCE_TIMEOUT;
    let mut watchdog = CodexTurnProgressWatchdog::new(Duration::from_secs(300), post_tool);
    watchdog.start_turn("turn-1", start);
    watchdog.start_tool("tool-1".into(), start);
    watchdog.record_reasoning_item(true, start);
    watchdog.complete_tool(Some("tool-1"), start);
    watchdog.observe_notification("item/completed:commandExecution", start);

    assert_eq!(
        watchdog.expired(start + post_tool - Duration::from_millis(1)),
        None
    );
    let expiry = watchdog
        .expired(start + post_tool)
        .expect("genuine silence after a tool result is still caught");
    assert_eq!(expiry.phase, CodexTurnWatchdogPhase::PostToolContinuation);
    assert_eq!(
        expiry.reasoning_items_since_tool, 0,
        "the tool boundary resets the count"
    );
    let details = expiry.details();
    assert_eq!(
        details["last_notification"],
        "item/completed:commandExecution"
    );
}

#[test]
fn a_started_compaction_holds_the_turn_past_the_post_tool_window() {
    let started = json!({
        "method": "item/started",
        "params": {"item": {"id": "compact-1", "type": "contextCompaction"}}
    });
    assert_eq!(
        notification_label(&Notification::parse(&started)),
        "item/started:contextCompaction"
    );

    let start = Instant::now();
    let general = Duration::from_secs(300);
    let post_tool = Duration::from_secs(120);
    let mut watchdog = CodexTurnProgressWatchdog::new(general, post_tool);
    watchdog.start_turn("turn-1", start);
    watchdog.start_tool("tool-1".into(), start);
    watchdog.complete_tool(Some("tool-1"), start);
    assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::PostToolContinuation);

    let compacting = start + Duration::from_secs(2);
    watchdog.record_compaction_started(compacting);
    watchdog.observe_notification("item/started:contextCompaction", compacting);
    assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::ProviderProgress);
    assert_eq!(watchdog.expired(start + post_tool), None);
    assert_eq!(
        watchdog.expired(compacting + general - Duration::from_millis(1)),
        None
    );
    let expiry = watchdog
        .expired(compacting + general)
        .expect("a compaction that never finishes still meets the general timeout");
    assert_eq!(expiry.phase, CodexTurnWatchdogPhase::ProviderProgress);
    assert_eq!(
        expiry.details()["last_notification"],
        "item/started:contextCompaction"
    );
}

#[test]
fn an_expiry_after_an_unknown_notification_names_its_method() {
    let msg = json!({"method": "thread/somethingNew", "params": {}});
    let label = notification_label(&Notification::parse(&msg));
    assert_eq!(label, "unknown:thread/somethingNew");
    assert_eq!(
        notification_label(&Notification::parse(&json!({"params": {}}))),
        "unknown"
    );

    let start = Instant::now();
    let post_tool = Duration::from_secs(120);
    let mut watchdog = CodexTurnProgressWatchdog::new(Duration::from_secs(300), post_tool);
    watchdog.start_turn("turn-1", start);
    watchdog.start_tool("tool-1".into(), start);
    watchdog.complete_tool(Some("tool-1"), start);
    watchdog.observe_notification(label, start + Duration::from_secs(5));

    let details = watchdog
        .expired(start + post_tool)
        .expect("silence after an unknown notification is still caught")
        .details();
    assert_eq!(details["last_notification"], "unknown:thread/somethingNew");
    assert_eq!(details["last_notification_age_ms"], 115_000);
}

#[test]
fn turn_progress_watchdog_clear_turn_disarms_and_clears_tools() {
    let start = Instant::now();
    let mut watchdog =
        CodexTurnProgressWatchdog::new(Duration::from_secs(10), Duration::from_secs(3));
    watchdog.start_turn("turn-1", start);
    watchdog.start_tool("tool-1".to_string(), start);
    watchdog.clear_turn();

    assert!(watchdog.outstanding_tool_ids.is_empty());
    assert_eq!(watchdog.expired(start + Duration::from_secs(60)), None);
}
#[test]
fn a_host_served_call_holds_the_turn_past_the_general_timeout() {
    let start = Instant::now();
    let general = Duration::from_secs(10);
    let mut watchdog = CodexTurnProgressWatchdog::new(general, Duration::from_secs(3));
    watchdog.start_turn("turn-1", start);
    assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::ProviderProgress);

    let started_at = start + Duration::from_secs(5);
    let turn = watchdog
        .start_host_call("exec-1#host-0", started_at)
        .expect("an active turn takes the call");
    assert_eq!(turn, "turn-1");
    assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::ToolOutstanding);
    assert_eq!(watchdog.expired(started_at + general * 8), None);

    let answered_at = started_at + general * 8;
    assert!(watchdog.complete_host_call("exec-1#host-0", &turn, answered_at));
    assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::PostToolContinuation);
    assert_eq!(
        watchdog.expired(answered_at + Duration::from_secs(2)),
        None,
        "post-tool timing starts from the answer"
    );
    assert_eq!(
        watchdog
            .expired(answered_at + Duration::from_secs(3))
            .unwrap()
            .phase,
        CodexTurnWatchdogPhase::PostToolContinuation
    );
}
#[test]
fn a_host_call_outlives_the_exec_item_that_made_it() {
    let start = Instant::now();
    let mut watchdog =
        CodexTurnProgressWatchdog::new(Duration::from_secs(10), Duration::from_secs(3));
    watchdog.start_turn("turn-1", start);
    watchdog.start_tool("exec-item".into(), start);
    let turn = watchdog.start_host_call("exec-1#host-0", start).unwrap();

    watchdog.complete_tool(Some("exec-item"), start + Duration::from_secs(1));
    assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::ToolOutstanding);
    assert_eq!(watchdog.expired(start + Duration::from_secs(60)), None);
    assert!(watchdog.complete_host_call("exec-1#host-0", &turn, start + Duration::from_secs(60)));
    assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::PostToolContinuation);
}
#[test]
fn a_host_call_never_arms_or_moves_a_turn_it_did_not_start_under() {
    let start = Instant::now();
    let mut watchdog =
        CodexTurnProgressWatchdog::new(Duration::from_secs(10), Duration::from_secs(3));
    assert_eq!(watchdog.start_host_call("idle#host-0", start), None);
    assert!(watchdog.active_turn_id.is_none());
    assert!(watchdog.outstanding_tool_ids.is_empty());

    watchdog.start_turn("turn-1", start);
    let turn = watchdog.start_host_call("exec-1#host-1", start).unwrap();
    watchdog.clear_turn();
    assert!(!watchdog.complete_host_call("exec-1#host-1", &turn, start));
    assert!(watchdog.active_turn_id.is_none());

    watchdog.start_turn("turn-2", start);
    assert!(!watchdog.complete_host_call("exec-1#host-1", &turn, start));
    assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::ProviderProgress);
    assert_eq!(watchdog.active_turn_id.as_deref(), Some("turn-2"));
}
#[test]
fn the_gateway_registry_reaches_the_codex_watchdog() {
    use crate::agent_process::host_calls::{HostCallWitness, HostCallWitnesses};
    let registry = HostCallWitnesses::default();
    let watchdog = Arc::new(Mutex::new(CodexTurnProgressWatchdog::new(
        Duration::from_secs(10),
        Duration::from_secs(3),
    )));
    let witness: std::sync::Weak<dyn HostCallWitness> = Arc::downgrade(&watchdog) as _;
    registry.register("run-1", witness);
    watchdog
        .lock()
        .unwrap()
        .start_turn("turn-1", Instant::now());

    let serving = registry.serve("run-1", Some("exec-1")).unwrap();
    assert_eq!(
        watchdog.lock().unwrap().phase,
        CodexTurnWatchdogPhase::ToolOutstanding
    );
    drop(serving);
    assert_eq!(
        watchdog.lock().unwrap().phase,
        CodexTurnWatchdogPhase::PostToolContinuation
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn a_cairn_settlement_disarms_only_the_lease_armed_for_its_turn() {
    use crate::agent_process::host_calls::TurnSettleWitness;
    use crate::runs::watchdog_ledger::{
        arm_watchdog, claim_watchdog_recovery, expire_watchdog, get_watchdog_lease,
        list_watchdog_lifecycle, NewWatchdogLease, WatchdogIdentity, WatchdogLeaseState,
        WatchdogLifecycleKind, WatchdogPhase,
    };
    let dir = tempfile::tempdir().unwrap().keep();
    let db = Arc::new(
        LocalDb::open_migrated_for_test(dir.join("settle.db"))
            .await
            .unwrap(),
    );
    db.execute_batch(
        "INSERT INTO sessions (id, chat_id, backend, status, sequence, created_at, updated_at)
               VALUES ('session', 'chat', 'codex', 'open', 1, 1, 1);
             INSERT INTO runs (id, status, session_id, created_at, updated_at, start_mode)
               VALUES ('run', 'live', 'session', 1, 1, 'new');",
    )
    .await
    .unwrap();
    let lease_for = |provider_turn_id: &str| WatchdogIdentity {
        run_id: "run".into(),
        session_id: "session".into(),
        provider_turn_id: provider_turn_id.into(),
        generation: format!("generation-{provider_turn_id}"),
    };
    let arm = |identity: WatchdogIdentity| {
        let db = db.clone();
        async move {
            assert!(arm_watchdog(
                &db,
                NewWatchdogLease {
                    identity,
                    runner_boot_id: "boot".into(),
                    phase: WatchdogPhase::PostToolContinuation,
                    phase_deadline_at: 400,
                    now: 100,
                },
                Uuid::new_v4().to_string(),
            )
            .await
            .unwrap());
        }
    };
    let lease_state = |provider_turn_id: &'static str| {
        let db = db.clone();
        async move {
            get_watchdog_lease(&db, "run", "session", provider_turn_id)
                .await
                .unwrap()
                .unwrap()
        }
    };
    let settler = CodexLeaseSettler {
        state: Arc::new(Mutex::new(CodexTurnProgressWatchdog::new(
            Duration::from_millis(1),
            Duration::from_millis(1),
        ))),
        identity: Arc::new(Mutex::new(None)),
        db: db.clone(),
    };

    let first = lease_for("provider-1");
    arm(first.clone()).await;
    settler.install(first.clone(), Some("cairn-1"));
    settler.turn_settled("cairn-other", "turn_settled");
    assert_eq!(
        lease_state("provider-1").await.state,
        WatchdogLeaseState::Active
    );
    assert_eq!(
        settler.state.lock().unwrap().active_turn_id.as_deref(),
        Some("provider-1")
    );

    settler.turn_settled("cairn-1", "turn_settled");
    let lease = lease_state("provider-1").await;
    assert_eq!(lease.state, WatchdogLeaseState::Disarmed);
    assert_eq!(lease.terminal_reason.as_deref(), Some("turn_settled"));
    assert!(list_watchdog_lifecycle(&db, &first)
        .await
        .unwrap()
        .iter()
        .any(|event| event.kind == WatchdogLifecycleKind::Disarmed
            && event.reason.as_deref() == Some("turn_settled")));
    assert!(settler.identity.lock().unwrap().is_none());

    std::thread::sleep(Duration::from_millis(10));
    let mut recovered = Vec::new();
    WatchdogWorker::default().tick(&settler.state, &settler.identity, &db, |id, _| {
        recovered.push(id.clone())
    });
    assert!(recovered.is_empty(), "{recovered:?}");
    assert_eq!(
        lease_state("provider-1").await.state,
        WatchdogLeaseState::Disarmed
    );

    let second = lease_for("provider-2");
    arm(second.clone()).await;
    settler.install(second.clone(), Some("cairn-2"));
    settler.turn_settled("cairn-1", "turn_settled");
    assert_eq!(
        lease_state("provider-2").await.state,
        WatchdogLeaseState::Active
    );
    assert!(expire_watchdog(&db, &second, 500).await.unwrap());
    assert!(claim_watchdog_recovery(&db, &second, 501).await.unwrap());
    settler.turn_settled("cairn-2", "turn_settled");
    assert_eq!(
        lease_state("provider-2").await.state,
        WatchdogLeaseState::RecoveryClaimed
    );

    settler.turn_settled("cairn-3", "turn_settled");
    let third = lease_for("provider-3");
    arm(third.clone()).await;
    settler.install(third.clone(), Some("cairn-3"));
    let lease = lease_state("provider-3").await;
    assert_eq!(lease.state, WatchdogLeaseState::Disarmed);
    assert_eq!(lease.terminal_reason.as_deref(), Some("turn_settled"));
    assert!(settler.identity.lock().unwrap().is_none());
    assert!(settler.state.lock().unwrap().active_turn_id.is_none());

    let fourth = lease_for("provider-4");
    arm(fourth.clone()).await;
    settler.install(fourth.clone(), None);
    assert_eq!(
        lease_state("provider-4").await.state,
        WatchdogLeaseState::Active
    );
    assert_eq!(
        settler.state.lock().unwrap().active_turn_id.as_deref(),
        Some("provider-4")
    );
}

#[test]
fn late_completion_does_not_clear_newer_provider_turn() {
    let current = Arc::new(Mutex::new(Some("turn-2".to_string())));
    let watchdog = Arc::new(Mutex::new(CodexTurnProgressWatchdog::new(
        Duration::from_secs(10),
        Duration::from_secs(3),
    )));
    watchdog
        .lock()
        .unwrap()
        .start_turn("turn-2", Instant::now());

    clear_provider_turn_if_current(Some("turn-1"), &current, &watchdog);

    assert_eq!(current.lock().unwrap().as_deref(), Some("turn-2"));
    assert_eq!(
        watchdog.lock().unwrap().active_turn_id.as_deref(),
        Some("turn-2")
    );
}
