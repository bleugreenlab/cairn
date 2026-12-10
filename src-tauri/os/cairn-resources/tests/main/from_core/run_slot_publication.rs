//! Moved from cairn-core `mcp/handlers/run/mod.rs` (`slot_publication_tests`).

use cairn_core::internal::jj::tests::git_stdout;
use cairn_core::internal::mcp::handlers::run::output::run_envelope;
use cairn_core::internal::mcp::handlers::run::slot_publication_testing::*;
use cairn_core::internal::mcp::handlers::run::*;
use cairn_core::internal::mcp::types::McpCallbackRequest;

/// The exclusion is read under the barrier's guard, not only at
/// preparation: an unrelated batch that parks after the delta was prepared
/// still holds the landing, and the sealed delta is held exactly as sealed.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_captured_committing_batch_holds_actual_writers_before_grace() {
    let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_batch_that_parks_after_preparation: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    seed_publisher_agent(&orch).await;
    let prepared =
        prepare_slot_publication(&orch, &fx.target, &fx.request, &fx.delta, "the batch", None)
            .await
            .expect("the delta prepares");
    assert!(
        prepared.coordinate.is_ok(),
        "nothing was in flight at preparation"
    );
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: fx.home().to_string_lossy().into_owned(),
        run_id: Some("run-feature".into()),
        tool: "run".into(),
        tool_use_id: Some("capturing-call".into()),
        payload: serde_json::json!({"commands":[{"command":"true"}],"commit_msg":"batch"}),
        origin: None,
    };
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        std::time::Duration::from_secs(120),
        std::time::Duration::from_secs(5),
        std::time::Duration::from_secs(180),
        None,
    );
    let control = BatchControl::new(true);
    let _live = detached::LiveBatch::claim(&control);
    let captured = capture_current_for_batch(&orch, &request, &control, true, deadlines)
        .await
        .expect("capture and durable admission");
    assert_eq!(captured.commit_id, fx.base);
    assert!(tokio::time::Instant::now() < deadlines.grace);
    let row = detached::load(&orch.db.local, &control.request_id)
        .await
        .unwrap()
        .expect("authority is durable before grace");
    assert!(row.holds_branch);
    assert_eq!(
        detached::sweep_unreported(&orch).await,
        0,
        "live preparation has no resolver yet"
    );
    assert_eq!(row.reason, detached::INLINE_CAPTURE);
    assert!(row.settlement.is_none(), "preparation has not run");
    assert_eq!(
        capture_current_for_batch(&orch, &request, &control, true, deadlines)
            .await
            .expect("its own provisional durable record is reused")
            .commit_id,
        captured.commit_id,
    );
    let other = BatchControl::new(true);
    let other_capture = capture_current_for_batch(&orch, &request, &other, true, deadlines)
        .await
        .expect("another committing capture moves no bookmark");
    assert_eq!(other_capture.commit_id, captured.commit_id);
    assert!(other.recorded_db().is_some());
    detached::settle_answered_inline(
        &orch,
        &orch.db.local,
        &other.request_id,
        "ok",
        "second capture finished",
    )
    .await;
    let mut writer = request.clone();
    writer.tool = "write".into();
    writer.tool_use_id = Some("writer-blocked".into());
    writer.payload = serde_json::json!({
        "changes":[{"target":"file:writer.txt","mode":"create","payload":{"content":"writer"}}],
        "commit_msg":"sibling writer"
    });
    cairn_core::internal::mcp::handlers::write::handle_write(&orch, &writer).await;
    assert_eq!(
        fx.bookmark(),
        fx.base,
        "the actual writer was refused before grace"
    );

    let (_, landed) = delta_barrier(
        &orch,
        Some(fx.store()),
        "slot publication test",
        false,
        own_delta(&fx, &fx.request, &fx.delta, "the batch", prepared),
    )
    .await;
    let held = match landed {
        Err(SlotPublicationError::Held { held, .. }) => *held,
        other => panic!("a batch in flight at landing holds it, got {other:?}"),
    };
    assert_eq!(
        git_stdout(
            &fx.repository,
            &["rev-parse", &held.reference.clone().expect("ref-protected")]
        ),
        fx.delta.delta_commit
    );
    assert_eq!(fx.bookmark(), fx.base, "the branch did not move");

    // A synchronous preparation failure still answers through the ordinary
    // call tail, retiring the authority without a notice or a turn wake.
    let (tx, rx) = tokio::sync::oneshot::channel();
    tx.send(BatchAnswer::from_envelope(run_envelope(
        "preparation refused".into(),
        Vec::new(),
    )))
    .unwrap_or_else(|_| panic!("the receiver is waiting"));
    let answer = answer_call(&orch, &request, deadlines, control.clone(), rx).await;
    assert!(answer.contains("preparation refused"));
    let row = detached::load(&orch.db.local, &control.request_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, detached::DetachedState::Settled);
    assert!(row.notified_ms.is_none(), "inline delivery owes no notice");
    assert!(
        cairn_core::messages::side_channel::peek_pending_side_channel_for_job_async(
            &orch.db.local,
            FEATURE_JOB
        )
        .await
        .unwrap()
        .is_empty()
    );

    // Cancellation may answer before preparation reaches its stop boundary.
    // A late authority record still has a receiver that retires it quietly.
    let late = BatchControl::new(true);
    let (late_tx, late_rx) = tokio::sync::oneshot::channel();
    let mut cancelled = CallAnswer {
        orch: orch.clone(),
        request: request.clone(),
        control: late.clone(),
        deadlines,
        rx: Some(late_rx),
        held: None,
        arming: None,
        detached: None,
        never_parks: false,
        turn_id: None,
        answered: false,
    };
    cancelled
        .cancel_in_time("test cancellation before capture returns")
        .await;
    record_detached(&orch, &request, &late, detached::INLINE_CAPTURE)
        .await
        .expect("a late capture record");
    let _ = late_tx.send(BatchAnswer::from_envelope(run_envelope(
        RunFailure::Cancelled(None).text(),
        Vec::new(),
    )));
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if detached::load(&orch.db.local, &late.request_id)
                .await
                .unwrap()
                .unwrap()
                .state
                == detached::DetachedState::Settled
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the cancellation's receiver drains the late result");
    assert!(
        cairn_core::messages::side_channel::peek_pending_side_channel_for_job_async(
            &orch.db.local,
            FEATURE_JOB
        )
        .await
        .unwrap()
        .is_empty()
    );

    // A cancellation that loses to settlement still delivers the real
    // answer through the same authority-retirement path.
    let settling = BatchControl::new(true);
    record_detached(&orch, &request, &settling, detached::INLINE_CAPTURE)
        .await
        .expect("the settling batch has durable authority");
    assert!(settling.begin_settling());
    let (settled_tx, settled_rx) = tokio::sync::oneshot::channel();
    cancelled.control = settling.clone();
    cancelled.rx = Some(settled_rx);
    cancelled.answered = false;
    let _ = settled_tx.send(BatchAnswer::from_envelope(run_envelope(
        "settlement completed".into(),
        Vec::new(),
    )));
    let joined = cancelled
        .cancel_in_time("detachment failed during settlement")
        .await;
    assert!(joined.contains("settlement completed"));
    assert_eq!(
        detached::load(&orch.db.local, &settling.request_id)
            .await
            .unwrap()
            .unwrap()
            .state,
        detached::DetachedState::Settled,
    );
    assert!(
        cairn_core::messages::side_channel::peek_pending_side_channel_for_job_async(
            &orch.db.local,
            FEATURE_JOB
        )
        .await
        .unwrap()
        .is_empty()
    );

    // The same pause after a commitless capture grants no authority.
    let commitless = BatchControl::new(false);
    capture_current_for_batch(&orch, &request, &commitless, true, deadlines)
        .await
        .expect("commitless capture");
    assert!(commitless.recorded_db().is_none());
    writer.tool_use_id = Some("writer-after-inline".into());
    cairn_core::internal::mcp::handlers::write::handle_write(&orch, &writer).await;
    let head = fx.bookmark();
    assert_ne!(
        head, fx.base,
        "writer succeeds after settlement with a commitless batch paused"
    );
    assert_eq!(fx.blob(&head, "writer.txt"), "writer");
}
