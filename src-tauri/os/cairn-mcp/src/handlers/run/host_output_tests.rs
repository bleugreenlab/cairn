use super::host_batch::{
    run_host_items, run_suspendable_host_batch, HostBatch, BACKGROUND_REQUESTED,
    UNDECLARED_PAST_WINDOW,
};
use super::host_batch_testing::{
    batch_of, delivered, detached_state, envelope_text, eventually, mcp_item_named,
    run_batch_notices, scripted_tool, tool_result_containing, wait_row, FirstAnswer, REMINDER,
};
use cairn_common::run_contract::RUN_BATCH_CEILING_MS;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::bounds::response_item_bound;
use cairn_core::internal::runs::batches::control::Background;
use cairn_core::internal::runs::batches::output::{compose_run_output, RunOutputBudget};
use cairn_core::internal::runs::batches::settlement::{BatchAnswer, RUN_BATCH_SUSPENDED_MARKER};
use cairn_core::internal::runs::batches::testing::{env, env_capturing};
use cairn_core::internal::runs::batches::types::{ItemOutcome, RunSpec};
use cairn_core::internal::runs::batches::{cancel, detached};
use cairn_core::responses::Interruption;
use cairn_core_base::storage::RowExt as _;
use serde_json::json;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn slow_tool_progress_line() -> String {
    let shown: String = format!("thinking hard {}", "x".repeat(300))
        .chars()
        .take(200)
        .collect();
    format!("{shown}\u{2026} (2/5)")
}

fn slow_tool(
    orch: &Orchestrator,
    delay: Duration,
) -> (
    Arc<std::sync::atomic::AtomicBool>,
    impl Fn() -> Option<Option<u32>>,
) {
    let tool = scripted_tool(orch, delay, []);
    (tool.abandoned.clone(), move || *tool.sent.lock().unwrap())
}

fn mcp_item(timeout: Option<u32>) -> (String, RunSpec) {
    mcp_item_named("slow", timeout)
}

fn was(abandoned: &std::sync::atomic::AtomicBool) -> bool {
    abandoned.load(std::sync::atomic::Ordering::SeqCst)
}

#[tokio::test(flavor = "multi_thread")]
async fn an_mcp_item_result_past_45k_reaches_a_code_caller_whole() {
    let reports: Vec<serde_json::Value> = (0..600)
        .map(|id| json!({"id": id, "body": "r".repeat(100)}))
        .collect();
    let reply = json!({ "reports": reports }).to_string();
    assert!(reply.len() > 60_000);
    for model_facing in [false, true] {
        let orch = env().await;
        scripted_tool(
            &orch,
            Duration::ZERO,
            [("big", Duration::ZERO, FirstAnswer::Text(reply.clone()))],
        );
        let (mut settlement, mut batch) = batch_of(&orch, mcp_item_named("big", None), false).await;
        if model_facing {
            for payload in [&mut settlement.request.payload, &mut batch.request.payload] {
                cairn_common::protocol::stamp_callback_origin(
                    payload,
                    cairn_common::protocol::MODEL_FACING_ORIGIN,
                );
            }
        }
        let envelope =
            run_suspendable_host_batch(&orch, settlement, batch, Duration::from_secs(5)).await;
        let envelope: cairn_common::read::RunBatchEnvelope =
            serde_json::from_str(&envelope).unwrap();
        assert_eq!(envelope.over_ceiling, None);
        if model_facing {
            assert!(
                envelope.text.len() <= cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES
            );
        } else {
            let parsed: serde_json::Value = serde_json::from_str(&envelope.text)
                .unwrap_or_else(|error| panic!("{error}: {}", &envelope.text[..200]));
            assert_eq!(parsed["reports"].as_array().map(Vec::len), Some(600));
        }
    }
}

fn block_labels(edge: &cairn_common::read::AnchoredText) -> Vec<String> {
    edge.blocks()
        .into_iter()
        .map(|block| match block {
            cairn_common::read::OrderedBlock::Text(text) => format!("T:{text}"),
            cairn_common::read::OrderedBlock::Image(image) => format!("I:{}", image.data),
        })
        .collect()
}

fn joined_text(edge: &cairn_common::read::AnchoredText) -> String {
    edge.blocks()
        .into_iter()
        .filter_map(|block| match block {
            cairn_common::read::OrderedBlock::Text(text) => Some(text),
            cairn_common::read::OrderedBlock::Image(_) => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn png_base64() -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(b"\x89PNG\r\n\x1a\nfixture")
}

fn image_then_text() -> cairn_core::internal::gateway::McpToolCallResult {
    cairn_core::internal::gateway::McpToolCallResult {
        text: "its description".into(),
        images: vec![
            cairn_common::read::ImageBlock::inline("image/png", png_base64()).placed_at(0),
        ],
        links: Vec::new(),
    }
}

fn text_image_link_text() -> cairn_core::internal::gateway::McpToolCallResult {
    let text = "summary\n[linked resource] res://report\ntrailing prose";
    cairn_core::internal::gateway::McpToolCallResult {
        text: text.into(),
        images: vec![
            cairn_common::read::ImageBlock::inline("image/png", png_base64())
                .placed_at("summary\n".len()),
        ],
        links: Vec::new(),
    }
}

fn citation(envelope: &cairn_common::read::RunBatchEnvelope) -> String {
    let uri = envelope.images[0]
        .uri
        .as_deref()
        .unwrap_or_else(|| panic!("the image was promoted: {}", envelope.text));
    format!("![image]({uri})")
}

#[tokio::test(flavor = "multi_thread")]
async fn an_image_before_its_text_reaches_the_agent_first_with_its_citation() {
    let png = png_base64();
    let (envelope, edge) = delivered(image_then_text(), false).await;
    let cite = citation(&envelope);
    assert_eq!(
        block_labels(&edge),
        [
            format!("T:{cite}"),
            format!("I:{png}"),
            format!("T:its description{REMINDER}"),
        ]
    );
    assert_eq!(joined_text(&edge), edge.text());

    let (envelope, edge) = delivered(image_then_text(), true).await;
    let cite = citation(&envelope);
    assert_eq!(
        block_labels(&edge),
        [
            format!("T:=== cairn://mcp/fake/look ===\n{cite}"),
            format!("I:{png}"),
            format!("T:its description\n=== cairn://mcp/fake/after ===\nafter{REMINDER}"),
        ]
    );
    assert_eq!(joined_text(&edge), edge.text());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_image_between_text_and_a_link_holds_its_place() {
    let png = png_base64();
    let (envelope, edge) = delivered(text_image_link_text(), false).await;
    let cite = citation(&envelope);
    assert_eq!(
        block_labels(&edge),
        [
            format!("T:summary\n{cite}"),
            format!("I:{png}"),
            format!("T:[linked resource] res://report\ntrailing prose{REMINDER}"),
        ]
    );
    assert_eq!(joined_text(&edge), edge.text());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_text_then_image_result_arrives_exactly_as_it_always_did() {
    let png = png_base64();
    let result = cairn_core::internal::gateway::McpToolCallResult {
        text: "AX tree".into(),
        images: vec![cairn_common::read::ImageBlock::inline(
            "image/png",
            png.clone(),
        )],
        links: Vec::new(),
    };
    let (envelope, edge) = delivered(result, false).await;
    let cite = citation(&envelope);
    assert_eq!(envelope.text, format!("AX tree\n{cite}"));
    assert_eq!(envelope.images[0].at, None);
    assert_eq!(
        block_labels(&edge),
        [format!("T:AX tree\n{cite}{REMINDER}"), format!("I:{png}")]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_resumed_batch_reports_only_the_images_it_could_not_store() {
    let resumed = |envelope: &cairn_common::read::RunBatchEnvelope| {
        BatchAnswer::from_envelope(serde_json::to_string(envelope).unwrap()).resume_text
    };
    let (mut envelope, _) = delivered(image_then_text(), false).await;
    assert!(envelope.text.contains(&citation(&envelope)));
    assert_eq!(resumed(&envelope), envelope.text);

    envelope.images[0].uri = None;
    let text = resumed(&envelope);
    assert!(
        text.contains("1 image block(s) from this batch could not be carried"),
        "{text}"
    );
}

fn asks_after_park() -> (&'static str, Duration, FirstAnswer) {
    (
        "ask",
        Duration::from_millis(800),
        FirstAnswer::InputRequired {
            input_requests: json!([{"id": "approval"}]),
            request_state: Some("round-1".into()),
        },
    )
}

async fn handed_over(orch: &Orchestrator) -> String {
    let (id, state, kind, turn, resolution) = eventually(Duration::from_secs(10), || async {
            let row = orch
                .db
                .local
                .query_one(
                    "SELECT id, state, kind, predecessor_turn_id, resolution_json FROM agent_waits WHERE run_id='run-1' AND tool_use_id='tool-1'",
                    (),
                    |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?, row.opt_text(4)?)),
                )
                .await
                .ok()?;
            (row.1 != "pending" || row.2 != "run_batch").then_some(row)
        })
        .await
        .expect("the batch's row changes");
    assert_eq!(
        (state.as_str(), kind.as_str()),
        ("pending", "mcp_continuation"),
        "the batch's row becomes the continuation; it settled with {resolution:?}"
    );
    assert_eq!(
        turn, "pred-turn",
        "the continuation answers the batch's turn"
    );
    id
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_after_a_handoff_still_interrupts_the_rest_of_its_batch() {
    let orch = env().await;
    let tool = scripted_tool(&orch, Duration::from_secs(30), [asks_after_park()]);
    let (settlement, mut batch) = batch_of(&orch, mcp_item_named("ask", Some(60_000)), true).await;
    let (header, spec) = mcp_item(Some(60_000));
    batch.resolved.push((header, Ok(spec)));

    let text =
        run_suspendable_host_batch(&orch, settlement, batch, Duration::from_millis(100)).await;
    assert!(text.contains(RUN_BATCH_SUSPENDED_MARKER), "{text}");
    handed_over(&orch).await;
    assert!(
        !was(&tool.abandoned),
        "the rest of the batch is still running"
    );

    cairn_core::internal::orchestrator::lifecycle::stop_active_turn_for_run(
        &orch,
        "run-1",
        cairn_core::internal::orchestrator::lifecycle::ExternalStop::Operator,
    );
    eventually(Duration::from_secs(5), || async {
        was(&tool.abandoned).then_some(())
    })
    .await
    .expect("the stop interrupts the batch's other item");
}

#[tokio::test]
async fn an_mcp_call_runs_to_its_declared_bound_or_else_to_the_ceiling() {
    for timeout in [Some(45_000), None] {
        let orch = env().await;
        let (abandoned, sent) = slow_tool(&orch, Duration::from_secs(600));
        let (_, mut batch) = batch_of(&orch, mcp_item(timeout), true).await;
        // WHY: a paused clock auto-advances whenever the runtime idles, so any database
        // await in the item would race it.
        batch.run_context = None;

        tokio::time::pause();
        let started = tokio::time::Instant::now();
        let outcomes = run_host_items(&orch, batch, None, None).await;
        // WHY: a paused clock fires a timer a wheel tick past its deadline, so the elapsed
        // bounds below leave slack.
        let elapsed = started.elapsed();
        tokio::time::resume();
        assert_eq!(outcomes.len(), 1);
        let body = &outcomes[0].body;
        match timeout {
            Some(_) => {
                assert!(
                    elapsed >= Duration::from_secs(45) && elapsed < Duration::from_secs(46),
                    "{elapsed:?}"
                );
                assert!(!outcomes[0].succeeded);
                assert!(
                    body.contains("timed out at the 45 s bound its caller requested."),
                    "{body}"
                );
                assert_eq!(sent(), Some(Some(45_000)));
                assert!(
                    was(&abandoned),
                    "the timed-out call was dropped, so cancelled"
                );
            }
            None => {
                assert!(
                    elapsed >= Duration::from_secs(600) && elapsed < Duration::from_secs(601),
                    "{elapsed:?}"
                );
                assert!(outcomes[0].succeeded, "{body}");
                assert_eq!(sent(), Some(Some(RUN_BATCH_CEILING_MS)));
                assert!(!was(&abandoned));
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_mcp_call_past_its_window_suspends_when_declared_and_goes_to_the_background_otherwise() {
    let (orch, emitted) = env_capturing().await;
    let tool = scripted_tool(&orch, Duration::from_secs(30), []);
    let abandoned = tool.abandoned.clone();
    let (settlement, batch) = batch_of(&orch, mcp_item(Some(60_000)), true).await;

    let text =
        run_suspendable_host_batch(&orch, settlement, batch, Duration::from_millis(100)).await;
    assert!(text.contains(RUN_BATCH_SUSPENDED_MARKER), "{text}");
    assert!(was(&tool.asked_progress), "the call asked for progress");
    let line = slow_tool_progress_line();
    let progress: Vec<serde_json::Value> = emitted
        .events_named("run-output")
        .into_iter()
        .filter(|event| event["stream"] == "progress" && event["toolUseId"] == "tool-1:0")
        .collect();
    let latest = progress.last().expect("the row's stream carries progress");
    assert_eq!(latest["chunk"], line.as_str(), "{progress:?}");
    assert!(latest["startedMs"].is_i64(), "{latest}");
    let (_, condition) = wait_row(&orch).await;
    let condition: serde_json::Value = serde_json::from_str(&condition).unwrap();
    let request_id = condition["request_id"].as_str().expect("a run batch wait");
    let page = detached::live_progress(&orch, request_id)
        .expect("the parked batch is live")
        .describe(chrono::Utc::now().timestamp_millis());
    assert!(
        page.starts_with("now running item 1 of 1 (`cairn://mcp/fake/slow`) for ")
            && page.ends_with(&format!("; its server last reported \"{line}\"")),
        "{page}"
    );
    orch.db
        .local
        .execute(
            "UPDATE agent_waits SET state='cancelled' WHERE run_id='run-1' AND state='pending'",
            (),
        )
        .await
        .unwrap();

    eventually(Duration::from_secs(5), || async {
        was(&abandoned).then_some(())
    })
    .await
    .expect("the in-flight MCP request is cancelled");
    assert!(tool_result_containing(&orch, "tool-1").await.is_none());
    eventually(Duration::from_secs(5), || async {
        emitted
            .events_named("run-complete")
            .iter()
            .any(|event| event["toolUseId"] == "tool-1:0")
            .then_some(())
    })
    .await
    .expect("the row's live stream ends with the call");

    let only_row = |orch: Orchestrator| async move {
        orch.db
            .local
            .query_text("SELECT request_id FROM run_batch_detached", ())
            .await
            .unwrap()
            .expect("the batch has its detached row")
    };
    let settled = |orch: Orchestrator, request_id: String| async move {
        eventually(Duration::from_secs(10), || async {
            (detached_state(&orch, &request_id).await.as_deref() != Some("running")).then_some(())
        })
        .await
        .expect("the background batch settles");
    };

    let orch = env().await;
    let (abandoned, sent) = slow_tool(&orch, Duration::from_millis(1_500));
    let (settlement, batch) = batch_of(&orch, mcp_item(None), true).await;
    let envelope =
        run_suspendable_host_batch(&orch, settlement, batch, Duration::from_millis(100)).await;
    let answer: cairn_common::read::RunBatchEnvelope = serde_json::from_str(&envelope).unwrap();
    assert!(!answer.is_error(), "{}", answer.text);
    for said in [
        "still running in the background",
        UNDECLARED_PAST_WINDOW,
        "Nothing was cancelled",
        "as a notice",
        "Do not call the tool again",
        "payload:{action:\"cancel\"}",
    ] {
        assert!(answer.text.contains(said), "{said}: {}", answer.text);
    }
    assert!(!was(&abandoned), "going to the background cancels nothing");
    let request_id = only_row(orch.clone()).await;
    let page = detached::live_progress(&orch, &request_id)
        .expect("the background batch is live")
        .describe(chrono::Utc::now().timestamp_millis());
    assert!(
        page.ends_with(&format!(
            "; its server last reported \"{}\"",
            slow_tool_progress_line()
        )),
        "{page}"
    );
    assert!(
        answer
            .text
            .contains(&format!("`cairn:@/requests/{request_id}`")),
        "{}",
        answer.text
    );
    settled(orch.clone(), request_id.clone()).await;
    assert_eq!(
        detached_state(&orch, &request_id).await.as_deref(),
        Some("settled")
    );
    assert_eq!(
        run_batch_notices(&orch).await,
        1,
        "its result reaches the job"
    );
    assert!(!was(&abandoned), "the call ran to its own answer");
    assert_eq!(sent(), Some(Some(RUN_BATCH_CEILING_MS)));

    let orch = env().await;
    let (abandoned, _) = slow_tool(&orch, Duration::from_secs(30));
    let (header, mut spec) = mcp_item(Some(60_000));
    if let RunSpec::McpCall(call) = &mut spec {
        call.background = Some(true);
    }
    let (settlement, batch) = batch_of(&orch, (header, spec), true).await;
    let started = Instant::now();
    let text = envelope_text(
        &run_suspendable_host_batch(&orch, settlement, batch, Duration::from_secs(5)).await,
    );
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "answered after {:?}",
        started.elapsed()
    );
    assert!(text.contains(BACKGROUND_REQUESTED), "{text}");
    let request_id = only_row(orch.clone()).await;
    let report = cancel::cancel_batch(
        &orch,
        &orch.db.local,
        &request_id,
        "operator",
        Duration::from_secs(5),
    )
    .await;
    assert!(
        matches!(report, cancel::CancelReport::Stopped { .. }),
        "{report:?}"
    );
    eventually(Duration::from_secs(5), || async {
        was(&abandoned).then_some(())
    })
    .await
    .expect("the cancel drops the call at the server");
    settled(orch.clone(), request_id).await;
    assert_eq!(
        run_batch_notices(&orch).await,
        1,
        "the cancel reaches the job"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_principal_cancel_names_its_canceller_under_either_output_budget() {
    let orch = env().await;
    let (abandoned, _) = slow_tool(&orch, Duration::from_secs(30));
    let (_, batch) = batch_of(&orch, mcp_item(Some(60_000)), true).await;
    let (interrupter, interrupt) = cairn_core::responses::interruption();

    let (mut outcomes, ()) = tokio::join!(
        run_host_items(&orch, batch, Some(&interrupt), None),
        async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            interrupter.interrupt(Interruption::Cancelled("cancelled by operator".into()));
        }
    );
    assert!(was(&abandoned));
    let named = "stopped: cancelled by operator.";
    assert!(outcomes[0].body.contains(named), "{}", outcomes[0].body);
    outcomes.push(ItemOutcome {
        header: "cargo nextest run".into(),
        body: "x".repeat(200_000),
        succeeded: true,
        exit_code: None,
        ended: cairn_common::read::RunItemEnd::Exited,
        suspended: false,
        images: Vec::new(),
        tracked_modifications: None,
        data: None,
        whole: false,
    });

    for budget in [
        RunOutputBudget::Context {
            byte_ceiling: cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES,
        },
        RunOutputBudget::Whole {
            byte_ceiling: 1 << 20,
            batch_wire_ceiling: 12 << 20,
        },
    ] {
        let composed = compose_run_output(&outcomes, budget);
        assert!(
            composed.text.contains(named),
            "{budget:?}: {}",
            composed.text
        );
        assert_eq!(composed.over_ceiling, None, "{budget:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_that_cannot_park_ends_its_mcp_call_at_the_window_and_says_why() {
    let orch = env().await;
    let (abandoned, _) = slow_tool(&orch, Duration::from_secs(6));
    let (settlement, batch) = batch_of(&orch, mcp_item(Some(5_000)), false).await;

    run_suspendable_host_batch(&orch, settlement, batch, Duration::from_millis(200)).await;
    assert!(was(&abandoned));
    let parked: i64 = orch
        .db
        .local
        .query_one("SELECT COUNT(*) FROM agent_waits", (), |row| row.i64(0))
        .await
        .unwrap();
    assert_eq!(parked, 0, "nothing was parked");
}

#[test]
fn a_response_is_bounded_by_the_ceiling_and_decide_by_the_host_item_cap() {
    let ceiling = Duration::from_millis(u64::from(RUN_BATCH_CEILING_MS));
    let asked = response_item_bound(Some(310_000));
    assert_eq!(asked.limit, Duration::from_secs(310));
    assert_eq!(asked.cap, None, "an ask under the ceiling is its own bound");
    let unasked = response_item_bound(None);
    assert_eq!(unasked.limit, ceiling);
    assert_eq!(response_item_bound(Some(u32::MAX)).limit, ceiling);

    let host = |spec: RunSpec| HostBatch {
        sent_payload: json!({}),
        request: McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: String::new(),
            run_id: None,
            tool: "run".into(),
            tool_use_id: None,
            payload: json!({}),
            origin: None,
            callback_id: None,
        },
        cwd: String::new(),
        tool_use_id: String::new(),
        run_context: None,
        resolved: vec![(String::new(), Ok(spec))],
        sequential: false,
        stop_on_error: true,
    };
    assert!(!host(RunSpec::ModelDoor {
        door: cairn_common::run_contract::ModelDoor::Decide,
        args: json!({}),
        timeout: None
    })
    .may_outlive_grace());
    assert!(!host(RunSpec::ModelDoor {
        door: cairn_common::run_contract::ModelDoor::Embed,
        args: json!({}),
        timeout: None
    })
    .may_outlive_grace());
    assert!(
        host(RunSpec::ModelDoor {
            door: cairn_common::run_contract::ModelDoor::Complete,
            args: json!({}),
            timeout: None
        })
        .may_outlive_grace(),
        "a completion suspends like the response item it is"
    );
    assert!(host(RunSpec::ResponseCall {
        response_id: "slow".into(),
        project: None,
        args: json!({}),
        timeout: None,
        background: None,
    })
    .may_outlive_grace());
    assert!(host(mcp_item(None).1).may_outlive_grace());
}

#[test]
fn a_host_batch_goes_to_the_background_when_asked_or_when_an_mcp_call_declared_no_bound() {
    let host = |specs: Vec<RunSpec>| {
        HostBatch {
            sent_payload: json!({}),
            request: McpCallbackRequest {
                answer_bound_ms: None,
                thread_id: None,
                cwd: String::new(),
                run_id: None,
                tool: "run".into(),
                tool_use_id: None,
                payload: json!({}),
                origin: None,
                callback_id: None,
            },
            cwd: String::new(),
            tool_use_id: String::new(),
            run_context: None,
            resolved: specs
                .into_iter()
                .map(|spec| (String::new(), Ok(spec)))
                .collect(),
            sequential: false,
            stop_on_error: true,
        }
        .background()
    };
    let mcp = |timeout: Option<u32>, background: Option<bool>| {
        let (_, mut spec) = mcp_item(timeout);
        if let RunSpec::McpCall(call) = &mut spec {
            call.background = background;
        }
        spec
    };
    let response = |timeout: Option<u32>, background: Option<bool>| RunSpec::ResponseCall {
        response_id: "slow".into(),
        project: None,
        args: json!({}),
        timeout,
        background,
    };
    assert_eq!(host(vec![mcp(None, None)]), Background::PastWindow);
    assert_eq!(host(vec![mcp(Some(60_000), None)]), Background::Never);
    assert_eq!(host(vec![mcp(None, Some(false))]), Background::Never);
    assert_eq!(host(vec![mcp(Some(60_000), Some(true))]), Background::Now);
    assert_eq!(
        host(vec![response(None, None)]),
        Background::Never,
        "a response definition always declares its own timeout"
    );
    assert_eq!(host(vec![response(None, Some(true))]), Background::Now);
    assert_eq!(
        host(vec![mcp(Some(60_000), None), mcp(None, None)]),
        Background::PastWindow,
        "one undeclared call takes its declared sibling with it"
    );
    assert_eq!(
        host(vec![mcp(None, None), response(Some(1_000), Some(true))]),
        Background::Now
    );
    assert_eq!(
        host(vec![RunSpec::ModelDoor {
            door: cairn_common::run_contract::ModelDoor::Complete,
            args: json!({}),
            timeout: None,
        }]),
        Background::Never
    );
}
