use super::budget::{
    answer_reserve, append_timeout_summary, apply_run_item_timeouts, batch_ceiling_horizon_unix_ms,
    batch_execution_budget_ms, declared_items, room_wait_horizon, run_grace_window,
    timeout_summary, CallDeadlines, CANCEL_MARGIN, RUN_BATCH_CEILING, RUN_GRACE_WINDOW,
};
use super::classes::{drop_classes_that_do_not_raise, resolve_batch_items};
use super::correlation::{batch_identity, is_this_batchs_call};
use super::entry::reply_envelope;
use super::placement::{CapacityWait, HomeExecutor};
use super::prepare::batch_statement;
use super::testing::{shell, test_placement};
use cairn_common::executor_protocol::{CellCommandClass, PinBasis};
use cairn_common::run_contract::{clamp_run_item_timeout_ms, RUN_BATCH_CEILING_MS};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::runs::batches::bounds::{
    clamp_host_item_timeout_ms, host_item_bound, MAX_HOST_ITEM_TIMEOUT_MS,
};
use cairn_core::internal::runs::batches::output::run_envelope;
use cairn_core::internal::runs::batches::records::BatchResidence;
use cairn_core::internal::runs::batches::settlement::{RunFailure, RUN_BATCH_SUSPENDED_MARKER};
use cairn_core::internal::runs::batches::types::{build_slot_command_parts, RunPayload, RunSpec};
use cairn_core::internal::runs::tool_use_correlation::Claim;
use cairn_fleet::placement_record::WaitHorizon;

fn script(timeout: Option<u32>) -> (String, Result<RunSpec, String>) {
    (
        "script".into(),
        Ok(RunSpec::Script {
            admission: None,
            program: "true".into(),
            args: Vec::new(),
            timeout,
            stdin: None,
        }),
    )
}

fn process_timeout(spec: &(String, Result<RunSpec, String>)) -> Option<u32> {
    match &spec.1 {
        Ok(RunSpec::Shell { timeout, .. } | RunSpec::Script { timeout, .. }) => *timeout,
        _ => None,
    }
}

#[test]
fn an_omitted_timeout_runs_to_completion_and_only_the_ceiling_clamps() {
    assert_eq!(
        clamp_run_item_timeout_ms(Some(u32::MAX)),
        RUN_BATCH_CEILING_MS
    );
    assert_eq!(
        std::time::Duration::from_millis(u64::from(RUN_BATCH_CEILING_MS)),
        RUN_BATCH_CEILING
    );
}

#[test]
fn run_item_timeouts_settle_once_and_never_undercut_an_explicit_bound() {
    let mut resolved = vec![
        shell(None),
        script(None),
        shell(Some(1_800)),
        shell(Some(3_600_000)),
    ];

    apply_run_item_timeouts(&mut resolved);

    assert_eq!(process_timeout(&resolved[0]), Some(RUN_BATCH_CEILING_MS));
    assert_eq!(process_timeout(&resolved[1]), Some(RUN_BATCH_CEILING_MS));
    assert_eq!(process_timeout(&resolved[2]), Some(1_800));
    assert_eq!(process_timeout(&resolved[3]), Some(3_600_000));
}

#[test]
fn a_host_item_is_bounded_by_what_its_transport_can_actually_honor() {
    assert_eq!(
        std::time::Duration::from_millis(u64::from(MAX_HOST_ITEM_TIMEOUT_MS)),
        RUN_GRACE_WINDOW
    );

    assert_eq!(
        clamp_host_item_timeout_ms(Some(u32::MAX)),
        Some(MAX_HOST_ITEM_TIMEOUT_MS)
    );
    assert_eq!(clamp_host_item_timeout_ms(Some(5_000)), Some(5_000));

    assert_eq!(clamp_host_item_timeout_ms(None), None);

    let mut resolved = vec![(
        "response".into(),
        Ok(RunSpec::ResponseCall {
            response_id: "test".into(),
            project: None,
            args: serde_json::json!({}),
            timeout: Some(310_000),
            background: None,
        }),
    )];
    apply_run_item_timeouts(&mut resolved);
    assert!(matches!(
        &resolved[0].1,
        Ok(RunSpec::ResponseCall {
            timeout: Some(310_000),
            ..
        })
    ));
}

#[test]
fn a_model_items_bound_records_whether_the_cap_or_the_caller_set_it() {
    use std::time::Duration;
    let cap = Duration::from_millis(u64::from(MAX_HOST_ITEM_TIMEOUT_MS));

    let over = host_item_bound(Some(310_000));
    assert_eq!(over.limit, cap);
    let capped = over.cap.as_ref().expect("the cap decided it");
    assert_eq!(capped.requested, Some(Duration::from_secs(310)));

    let unasked = host_item_bound(None);
    assert_eq!(unasked.limit, cap);

    let under = host_item_bound(Some(300));
    assert_eq!(under.limit, Duration::from_millis(300));
    assert_eq!(under.cap, None);
}

fn payload(value: serde_json::Value) -> RunPayload {
    serde_json::from_value(value).expect("a run payload")
}

#[tokio::test]
async fn an_exhausted_capacity_budget_links_its_request_lifecycle() {
    let mut wait = CapacityWait::new(Some(std::time::Duration::ZERO));
    let text = wait.hold("cairn:~/batches/5", "full").await.unwrap_err();
    assert!(text.contains("`cairn:~/batches/5`"), "{text}");
    let text = wait
        .hold_binding("cairn:~/batches/5", "store busy")
        .await
        .unwrap_err();
    assert!(
        text.contains("branch could not be bound at grant"),
        "{text}"
    );
    assert!(!text.contains("machine had no room"), "{text}");
}

#[tokio::test]
async fn exhausted_capacity_budgets_keep_millisecond_precision() {
    use std::time::{Duration, Instant};

    for (ms, duration) in [(900, "900ms"), (3_600, "3.6s")] {
        let budget = Duration::from_millis(ms);
        let mut wait = CapacityWait::new(Some(budget));
        wait.started = Instant::now() - budget;
        let text = wait.hold("cairn:~/batches/5", "full").await.unwrap_err();
        assert!(text.contains(duration), "{text}");
        assert!(text.contains(&format!("timeout: {ms} ms")), "{text}");
    }
}

#[test]
fn a_declared_budget_counts_from_when_the_batch_starts_waiting_for_room() {
    let mut placement = test_placement(false);
    placement.capacity_wait_budget = Some(std::time::Duration::from_secs(1));
    placement.ceiling_horizon_unix_ms = batch_ceiling_horizon_unix_ms(cairn_fleet::unix_time_ms());
    placement.template.wait_horizon_unix_ms = placement.ceiling_horizon_unix_ms;
    std::thread::sleep(std::time::Duration::from_millis(50));
    let before = cairn_fleet::unix_time_ms();
    let (wait, budget) = placement.begin_waiting_for_room();
    assert_eq!(budget, Some(WaitHorizon::DeclaredTimeout(1_000)));
    let after = cairn_fleet::unix_time_ms();
    let horizon = placement.template.wait_horizon_unix_ms;
    assert!(
        (before + 1_000..=after + 1_000).contains(&horizon),
        "horizon {horizon} not one second from [{before}, {after}]"
    );
    assert_eq!(wait.budget, Some(std::time::Duration::from_secs(1)));
    let home = HomeExecutor {
        executor_id: "local".into(),
    };
    let attempt = placement.attempt(Some(&home), true, BatchResidence::Home, PinBasis::Warmth);
    assert_eq!(attempt.wait_horizon_unix_ms, horizon);
}

#[test]
fn no_horizon_derived_for_a_batch_reaches_past_its_ceiling() {
    use std::time::Duration;

    let now = 1_000;
    let ceiling = now + 500;
    assert_eq!(
        room_wait_horizon(now, Some(Duration::from_secs(60)), ceiling),
        (ceiling, None)
    );
    assert_eq!(room_wait_horizon(now, None, ceiling), (ceiling, None));
    assert_eq!(
        room_wait_horizon(now, Some(Duration::from_millis(3_600)), now + 60_000),
        (now + 3_600, Some(WaitHorizon::DeclaredTimeout(3_600)))
    );
}

#[test]
fn short_timeouts_and_host_caps_are_visible_without_changing_the_envelope_verdict() {
    let shell_payload = payload(serde_json::json!({"commands":[{"command":"true","timeout":900}]}));
    let summary = timeout_summary(&shell_payload);
    let failure = RunFailure::NotExecuted("test failure".into()).envelope();
    let before = reply_envelope(failure.clone());
    let after = reply_envelope(append_timeout_summary(failure, &summary));
    assert_eq!(after.is_error(), before.is_error());
    assert_eq!(after.text, before.text);
    let (shown, _) = after.presented();
    assert!(shown.contains("0.9 s"));
    assert!(shown.contains("before it starts"));
    let marker = run_envelope(RUN_BATCH_SUSPENDED_MARKER.to_owned(), Vec::new());
    assert_eq!(append_timeout_summary(marker.clone(), &summary), marker);

    let capped = timeout_summary(&self::payload(
        serde_json::json!({"commands":[{"target":"cairn://models/embed","timeout":900_000}]}),
    ));
    assert!(capped.contains("2 min"));
    for unremarkable in [
        serde_json::json!({"commands":[{"command":"true"}]}),
        serde_json::json!({"commands":[{"command":"true","timeout":120_000}]}),
        serde_json::json!({"commands":[{"command":"true"},{"command":"true","timeout":900_000}]}),
    ] {
        assert_eq!(timeout_summary(&payload(unremarkable)), "");
    }
    let mixed = timeout_summary(&payload(
        serde_json::json!({"commands":[{"command":"true","timeout":900_000},{"command":"true","timeout":900}]}),
    ));
    assert!(mixed.starts_with("Item 2 timeout: 0.9 s."), "{mixed}");
    let skill = payload(serde_json::json!({"commands":[{
        "target":"cairn://p/cairn/skills/demo/scripts/check.sh","timeout":900
    }]}));
    let summary = timeout_summary(&skill);
    assert!(summary.contains("Batch queue wait limit: 0.9 s"));
    assert!(summary.contains("before it starts"));
}

#[test]
fn expanded_calls_size_transport_for_unknown_input_but_bound_the_codex_answer() {
    use cairn_common::callback_contract::{stated_answer_bound_ms, LONGEST_RUN_ANSWER_BOUND};

    for sent in [
        serde_json::json!({"from":"cairn:~/batches/1"}),
        serde_json::json!({"commands":[{"target":"cairn:~/tools/build"}]}),
    ] {
        let mut request = McpCallbackRequest {
            tool: "run".into(),
            payload: sent,
            ..Default::default()
        };
        cairn_common::protocol::stamp_callback_origin(
            &mut request.payload,
            cairn_common::protocol::MODEL_FACING_ORIGIN,
        );
        request.answer_bound_ms = stated_answer_bound_ms(&request);
        assert_eq!(
            request.answer_bound_ms,
            Some(LONGEST_RUN_ANSWER_BOUND.as_millis() as u64)
        );
        for (timeout, seconds) in [
            (serde_json::Value::Null, 120),
            (serde_json::json!(900_000), 900),
        ] {
            let expanded = serde_json::json!({"commands":[{"command":"true","timeout":timeout}]});
            let arrival = tokio::time::Instant::now();
            let deadlines = CallDeadlines::for_batch(arrival, &request, Some(&expanded));
            let work = std::time::Duration::from_secs(seconds);
            assert_eq!(deadlines.work - arrival, work);
            assert_eq!(
                deadlines.answer - CANCEL_MARGIN - arrival,
                work + answer_reserve() - CANCEL_MARGIN
            );
        }
        cairn_common::protocol::stamp_callback_origin(&mut request.payload, "sdk");
        let expanded = serde_json::json!({"commands":[{"command":"true"}]});
        for stated in [u64::MAX, 600_000] {
            request.answer_bound_ms = Some(stated);
            let arrival = tokio::time::Instant::now();
            let deadlines = CallDeadlines::for_batch(arrival, &request, Some(&expanded));
            assert_eq!(deadlines.work - arrival, RUN_GRACE_WINDOW);
            assert_eq!(
                deadlines.answer - arrival,
                std::time::Duration::from_millis(stated).min(LONGEST_RUN_ANSWER_BOUND),
            );
        }
    }
}

#[test]
fn the_host_and_the_client_compute_the_same_declared_need() {
    for (raw, sequential) in [
        (
            serde_json::json!({"commands":[{"command":"bun test"}]}),
            false,
        ),
        (
            serde_json::json!({"commands":[
                {"command":"a","timeout":1000},
                {"command":"b"}
            ]}),
            false,
        ),
        (
            serde_json::json!({"commands":[
                {"command":"a","timeout":1000},
                {"command":"b","timeout":4000}
            ]}),
            false,
        ),
        (
            serde_json::json!({"sequential": true, "commands":[
                {"command":"a","timeout":1000},
                {"command":"b","timeout":4000}
            ]}),
            true,
        ),
        (
            serde_json::json!({"commands":[
                {"target":"cairn://models/decide","timeout":600000},
                {"code":"1","interpreter":"python","repl":"s","timeout":600000}
            ]}),
            false,
        ),
    ] {
        assert_eq!(
            cairn_common::run_contract::declared_need(
                declared_items(&payload(raw.clone())),
                sequential
            ),
            cairn_common::run_contract::declared_need_of_payload(&raw),
            "{raw}"
        );
    }
}

#[test]
fn the_cell_request_budget_reflects_the_batch_not_a_fleet_default() {
    assert_eq!(
        batch_execution_budget_ms(&[shell(Some(3_000)), shell(Some(4_000))], true),
        7_000
    );
    assert_eq!(
        batch_execution_budget_ms(&[shell(Some(3_000)), shell(Some(4_000))], false),
        4_000
    );
    assert_eq!(
        batch_execution_budget_ms(&[shell(None)], false),
        RUN_BATCH_CEILING_MS
    );
    assert_eq!(
        batch_execution_budget_ms(&[shell(None), shell(None), shell(None)], true),
        RUN_BATCH_CEILING_MS
    );
}

#[test]
fn the_batch_ceiling_fails_loudly_and_names_the_remedy() {
    assert!(RUN_BATCH_CEILING > RUN_GRACE_WINDOW);
    assert!(RUN_BATCH_CEILING < std::time::Duration::from_secs(6 * 24 * 60 * 60));
}

#[test]
fn a_batch_correlates_with_its_call_across_encodings() {
    let model_emitted = serde_json::json!({
        "commands": [{ "command": "bun run test:rust", "description": "the suite" }],
        "commit_msg": "land it"
    });
    let re_serialized = serde_json::json!({
        "commands": [{
            "command": "bun run test:rust",
            "description": "the suite",
            "timeout": null,
            "target": null,
            "payload": null,
            "code": null,
            "background": null,
            "interpreter": null,
            "repl": null,
            "waitFor": null
        }],
        "sequential": null,
        "stop_on_error": null,
        "commit_msg": "land it",
        "branch": null
    });
    let expected = batch_identity(&re_serialized).expect("the callback payload is a batch");
    for name in ["run", "mcp__cairn__run"] {
        for summary in [None, Some("Run the suite")] {
            let mut input = model_emitted.clone();
            if let Some(summary) = summary {
                input["toolSummary"] = serde_json::json!(summary);
            }
            let event = serde_json::json!({"toolUses":[{
                "id":"provider-run-id", "name":name, "input":input
            }]})
            .to_string();
            assert_eq!(
                cairn_core::internal::runs::tool_use_correlation::claim_from_events(
                    &[event],
                    &std::collections::HashSet::new(),
                    |name, input| is_this_batchs_call(name, input, &expected),
                ),
                Claim::One("provider-run-id".into()),
                "{name} carrying this batch must correlate whatever the encoding"
            );
        }
    }
}

#[test]
fn a_different_batch_in_the_same_turn_is_not_this_call() {
    let expected = batch_identity(&serde_json::json!({
        "commands": [{ "command": "bun run test:rust" }]
    }))
    .expect("the callback payload is a batch");
    for (label, other) in [
        (
            "a different command",
            serde_json::json!({ "commands": [{ "command": "bun run check:rust" }] }),
        ),
        (
            "the same command under a different batch option",
            serde_json::json!({
                "commands": [{ "command": "bun run test:rust" }],
                "branch": "main"
            }),
        ),
        (
            "not a batch at all",
            serde_json::json!({ "paths": ["file:x"] }),
        ),
    ] {
        assert!(
            !is_this_batchs_call("run", &other, &expected),
            "{label} must not correlate"
        );
    }
    assert!(
        !is_this_batchs_call(
            "read",
            &serde_json::json!({ "commands": [{ "command": "bun run test:rust" }] }),
            &expected
        ),
        "only a run call can be a run batch's origin"
    );
}

#[test]
fn the_grace_override_moves_only_the_call_shape() {
    assert_eq!(run_grace_window(), RUN_GRACE_WINDOW);
    std::env::set_var("CAIRN_RUN_GRACE_MS", "25");
    assert_eq!(run_grace_window(), std::time::Duration::from_millis(25));
    std::env::set_var("CAIRN_RUN_GRACE_MS", "not-a-number");
    assert_eq!(run_grace_window(), RUN_GRACE_WINDOW);
    std::env::remove_var("CAIRN_RUN_GRACE_MS");
}

#[test]
fn described_recognized_check_keeps_display_and_executable_classification_separate() {
    let resolved = vec![(
        "Run Rust suite".to_string(),
        Ok(RunSpec::Shell {
            admission: None,
            command: "cargo test --workspace".to_string(),
            args: Vec::new(),
            timeout: None,
        }),
    )];

    let (command, command_class) = build_slot_command_parts(&resolved);

    assert_eq!(command, "Run Rust suite");
    assert_eq!(command_class, CellCommandClass::CargoTest);
}

#[test]
fn a_stated_class_that_does_not_raise_is_taken_off_and_named() {
    let mut payload = serde_json::json!({"commands": [
        {"command": "cargo test -p x", "admission": {"class": "cargoCheck"}},
        {"command": "cargo test -p x", "admission": {"class": "cargoTest", "exclusive": true}},
        {"command": "cargo check", "admission": {"class": "cargoTest"}},
        {"code": "x", "interpreter": "python", "admission": {"class": "vitest"}}
    ]});
    let mut adjustments = Vec::new();
    drop_classes_that_do_not_raise(&mut payload, &mut adjustments);
    let items = payload["commands"].as_array().unwrap();
    assert!(items[0].get("admission").is_none(), "{payload}");
    assert_eq!(
        items[1]["admission"],
        serde_json::json!({"exclusive": true})
    );
    assert_eq!(
        items[2]["admission"],
        serde_json::json!({"class": "cargoTest"})
    );
    assert_eq!(
        items[3]["admission"],
        serde_json::json!({"class": "vitest"})
    );
    let lines: Vec<String> = adjustments.iter().map(ToString::to_string).collect();
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(
        lines[0].contains("commands[0].admission.class")
            && lines[0].contains("the command classifies as cargoTest"),
        "{lines:?}"
    );

    let call = |class: &str, items: serde_json::Value| {
        let mut payload = serde_json::json!({"commands": items, "admission": {"class": class}});
        let mut adjustments = Vec::new();
        drop_classes_that_do_not_raise(&mut payload, &mut adjustments);
        (payload, adjustments)
    };
    let (payload, lines) = call(
        "cargoCheck",
        serde_json::json!([{"command": "true"}, {"command": "cargo test -p x"}]),
    );
    assert!(payload.get("admission").is_none(), "{payload}");
    assert!(
        lines[0].to_string().contains("`admission.class`")
            && lines[0]
                .to_string()
                .contains("commands classify as cargoTest"),
        "{lines:?}"
    );
    let (payload, lines) = call(
        "releaseBuild",
        serde_json::json!([{"command": "cargo test -p x"}]),
    );
    assert_eq!(payload["admission"]["class"], "releaseBuild");
    assert!(lines.is_empty(), "{lines:?}");
    let (payload, lines) = call(
        "vitest",
        serde_json::json!([{"code": "x", "interpreter": "python"}]),
    );
    assert_eq!(payload["admission"]["class"], "vitest");
    assert!(lines.is_empty(), "{lines:?}");
}

async fn stated_through_resolution(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    raw: serde_json::Value,
) -> (
    Option<cairn_common::executor_protocol::StatedAdmission>,
    Vec<Option<cairn_common::executor_protocol::StatedAdmission>>,
) {
    let (mut normalized, mut adjustments) =
        cairn_common::run_grammar::normalize_run_input(&raw).unwrap();
    drop_classes_that_do_not_raise(&mut normalized, &mut adjustments);
    let payload: RunPayload = serde_json::from_value(normalized.clone()).unwrap();
    let request = McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: std::env::temp_dir().to_string_lossy().into_owned(),
        run_id: None,
        tool: "run".to_string(),
        tool_use_id: None,
        payload: normalized,
        origin: None,
    };
    let resolved = resolve_batch_items(orch, &request, None, &payload).await;
    let items = resolved
        .iter()
        .map(|(_, spec)| match spec {
            Ok(RunSpec::Shell { admission, .. } | RunSpec::Script { admission, .. }) => *admission,
            _ => None,
        })
        .collect();
    (
        batch_statement(&resolved, payload.sequential.unwrap_or(false)),
        items,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_level_floor_is_the_batch_floor_after_resolution() {
    const GIB: u64 = 1 << 30;
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    let floor = |(stated, _): &(
        Option<cairn_common::executor_protocol::StatedAdmission>,
        Vec<Option<cairn_common::executor_protocol::StatedAdmission>>,
    )| stated.and_then(|stated| stated.memory_bytes);
    let items = |gib: [&str; 2]| {
        serde_json::json!([
            {"command": "true", "admission": {"memory": gib[0]}},
            {"command": "echo b", "admission": {"memory": gib[1]}}
        ])
    };

    let call_only = stated_through_resolution(
        &orch,
        serde_json::json!({
            "commands": [{"command": "true"}, {"command": "echo b"}],
            "admission": {"memory": "8GiB", "exclusive": true}
        }),
    )
    .await;
    assert_eq!(floor(&call_only), Some(8 * GIB));
    assert!(call_only.0.unwrap().exclusive);
    assert_eq!(
        call_only.1[0].and_then(|item| item.memory_bytes),
        Some(8 * GIB)
    );
    assert_eq!(call_only.1[1], None, "it travels on the first item alone");

    let item_only = stated_through_resolution(
        &orch,
        serde_json::json!({"commands": items(["2GiB", "3GiB"])}),
    )
    .await;
    assert_eq!(floor(&item_only), Some(5 * GIB), "parallel item floors sum");

    for (call, expected) in [("4GiB", 5), ("8GiB", 8)] {
        let mixed = stated_through_resolution(
            &orch,
            serde_json::json!({
                "commands": items(["2GiB", "3GiB"]),
                "admission": {"memory": call}
            }),
        )
        .await;
        assert_eq!(floor(&mixed), Some(expected * GIB), "call {call}");
    }

    let sequential = stated_through_resolution(
        &orch,
        serde_json::json!({
            "commands": items(["2GiB", "3GiB"]),
            "admission": {"memory": "4GiB"},
            "sequential": true
        }),
    )
    .await;
    assert_eq!(floor(&sequential), Some(4 * GIB));
}

#[test]
fn a_batch_class_is_raised_by_a_stated_class_and_never_read_from_code() {
    use cairn_common::executor_protocol::StatedAdmission;
    let script =
        |program: &str, args: &[&str], stdin: Option<&str>, class: Option<CellCommandClass>| {
            Ok(RunSpec::Script {
                program: program.into(),
                args: args.iter().map(|arg| arg.to_string()).collect(),
                timeout: None,
                stdin: stdin.map(str::to_string),
                admission: class.map(|class| StatedAdmission {
                    class: Some(class),
                    ..StatedAdmission::default()
                }),
            })
        };
    let shell = |command: &str, class: Option<CellCommandClass>| {
        Ok(RunSpec::Shell {
            command: command.into(),
            timeout: None,
            args: Vec::new(),
            admission: class.map(|class| StatedAdmission {
                class: Some(class),
                ..StatedAdmission::default()
            }),
        })
    };
    let class = |items: Vec<Result<RunSpec, String>>| {
        let resolved: Vec<_> = items
            .into_iter()
            .map(|spec| ("item".to_string(), spec))
            .collect();
        build_slot_command_parts(&resolved).1
    };
    let body = "subprocess.run(['cargo', 'build', '--release', '-j4'])";
    assert_eq!(
        class(vec![script("uv", &["run", "-"], Some(body), None)]),
        CellCommandClass::Other
    );
    assert_eq!(
        class(vec![script(
            "uv",
            &["run", "-"],
            Some(body),
            Some(CellCommandClass::ReleaseBuild)
        )]),
        CellCommandClass::ReleaseBuild
    );
    for (program, flag) in [("python3", "-c"), ("bun", "-e")] {
        assert_eq!(
            class(vec![script(program, &[flag, "# cargo test"], None, None)]),
            CellCommandClass::Other,
            "{program}"
        );
    }
    assert_eq!(
        class(vec![shell(
            "cargo test",
            Some(CellCommandClass::CargoCheck)
        )]),
        CellCommandClass::CargoTest
    );
    assert_eq!(
        class(vec![
            shell("cargo check", None),
            script(
                "uv",
                &["run", "-"],
                Some(body),
                Some(CellCommandClass::Vitest)
            ),
        ]),
        CellCommandClass::CargoCheck
    );
    assert_eq!(
        class(vec![
            shell("bunx vitest", None),
            script(
                "uv",
                &["run", "-"],
                Some(body),
                Some(CellCommandClass::CargoClippy)
            ),
        ]),
        CellCommandClass::CargoClippy
    );
}
