//! Message replacements that install, against a real orchestrator. Installing
//! composes the cold seed through the resource surface, so these run here; the
//! fixtures and the tests that never install are cairn-core's
//! `messages::replacement_lifecycle_tests`.

use cairn_core::internal::agent_process::process::RunHandle;
use cairn_core::messages::replacement_lifecycle_tests::*;
use cairn_core::runs::queries::restart_resume_tests::{host_recording, resume};

/// The common case end to end: an answered message is edited, the warm head is
/// stopped, the correction installs once and the launch adopts its run. The
/// same request again, and a later recovery pass, deliver nothing more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answered_message_is_replaced_once_and_the_launch_adopts_the_installed_run() {
    let job = "edit-done";
    let (orch, db, prompts, starts, _backend) = host_recording("replacement-done", false).await;
    use cairn_core::runs::queries::restart_resume_tests::{seed_node_job, seed_turn};
    let framing = "[Reference](cairn://p/cairn/1)\n[Attachment](cairn://p/cairn/1/images/1)\n\n";
    let comment = "comment été";
    let generated = format!("{framing}{comment}");
    let comment_ranges = Some(vec![
        cairn_db::operator_deliveries::AnnotationCommentRange {
            start: framing.len(),
            end: generated.len(),
        },
    ]);
    let source = cairn_db::operator_deliveries::OperatorSource {
        text: TYPO.into(),
        generated: generated.clone(),
        attachment_uris: vec!["cairn://p/cairn/1/images/1".into()],
        comment_ranges: comment_ranges.clone(),
    };
    seed_node_job(&db, job, 1, "active").await;
    seed_turn(
        &db,
        "turn-edit-done",
        job,
        Some("r-edit-done"),
        1,
        "complete",
        "initial",
        None,
    )
    .await;
    answer_operator_source(
        &orch,
        &db,
        job,
        "r-edit-done",
        "s-edit-done",
        "turn-edit-done",
        source,
    )
    .await;
    let request = edit_request(&orch, job, "k").await;

    let outcome = replace(&orch, request.clone()).await.unwrap().unwrap();
    assert_eq!(outcome.stage, ReplacementStage::Installed, "{outcome:?}");
    assert!(!fenced(job), "the fence lifts with the launch");
    let installed = operations(&db, job).await.remove(0);
    assert_adopted_once(&db, &prompts, job, &installed).await;
    let source: cairn_db::operator_deliveries::OperatorSource =
        serde_json::from_str(&installed.replacement_payload).unwrap();
    assert_eq!(source.text, CORRECTED);
    assert_eq!(source.generated, generated);
    assert_eq!(source.comment_ranges, comment_ranges);
    assert_eq!(source.attachment_uris, vec!["cairn://p/cairn/1/images/1"]);
    let sent = prompts_with(&prompts, CORRECTED, 1).await;
    assert_eq!(occurrences(&sent, &source.compose()), 1);
    let corrected = one_text(
        &db,
        "SELECT data FROM events WHERE id = ?1",
        installed.replacement_event_id.as_deref().unwrap(),
    )
    .await
    .unwrap();
    let corrected: serde_json::Value = serde_json::from_str(&corrected).unwrap();
    assert_eq!(corrected["content"], source.compose());
    assert!(
        !any_native_resume(&starts),
        "a cold replacement never resumes the provider conversation that holds the typo"
    );
    assert!(
        orch.process_state
            .find_process_by_session(&format!("s-{job}"))
            .is_none(),
        "the predecessor's warm process is released"
    );

    let repeat = replace(&orch, request).await.unwrap().unwrap();
    assert_eq!(repeat, outcome, "the same key answers the same operation");
    resume(&orch).await;
    assert_adopted_once(&db, &prompts, job, &installed).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn editing_an_opening_message_keeps_the_late_boundary_and_seed() {
    use cairn_core::internal::mcp::handlers::read::batch::testing::read_batch_envelope;
    use cairn_core::runs::queries::restart_resume_tests::{seed_node_job, seed_turn};
    use cairn_core::runs::queries::{list_job_transcript_window, TranscriptWindow};
    use cairn_db::storage::events::job_history::{load_job_history, HistoryMode};
    use cairn_db::turso::params;

    let job = "edit-inverted-opening";
    let run = "r-edit-inverted-opening";
    let session = "s-edit-inverted-opening";
    let turn = "turn-edit-inverted-opening";
    let (orch, db, prompts, _starts, _backend) =
        host_recording("replacement-inverted-opening", false).await;
    seed_node_job(&db, job, 1, "active").await;
    seed_turn(&db, turn, job, Some(run), 1, "complete", "initial", None).await;
    let seed = format!("e-{turn}");
    db.execute(
        "UPDATE events SET event_type = 'user:seed', timestamp = 100, created_at = 100 WHERE id = ?1",
        params![seed.as_str()],
    ).await.unwrap();
    db.execute(
        "INSERT INTO events (id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
         VALUES ('opening-boundary',?1,?2,?3,0,104,'system:session_boundary',?4,104)",
        params![run, session, turn, r#"{"raw":{"kind":"provider_change","fromBackend":"previous-provider","toBackend":"claude"}}"#],
    ).await.unwrap();
    let (original, sequence) = deliver_operator_source(
        &orch,
        &db,
        job,
        run,
        session,
        turn,
        cairn_db::operator_deliveries::OperatorSource {
            text: TYPO.into(),
            generated: String::new(),
            attachment_uris: Vec::new(),
            comment_ranges: None,
        },
    )
    .await;
    assert_eq!(sequence, 2);
    db.execute(
        "UPDATE events SET timestamp = 101, created_at = 101 WHERE id = ?1",
        params![original.as_str()],
    )
    .await
    .unwrap();
    let audit = load_job_history(&db, job, HistoryMode::Audit)
        .await
        .unwrap();
    assert_eq!(
        audit
            .iter()
            .map(|event| event.id.as_str())
            .collect::<Vec<_>>(),
        [seed.as_str(), original.as_str(), "opening-boundary"]
    );

    let outcome = replace(&orch, edit_request(&orch, job, "k").await)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcome.stage, ReplacementStage::Installed, "{outcome:?}");
    let installed = operations(&db, job).await.remove(0);
    assert_eq!(installed.abandoned_event_ids, [original.as_str()]);
    assert_ne!(installed.new_run_id.as_deref(), Some(run));
    assert_adopted_once(&db, &prompts, job, &installed).await;
    let correction = installed.replacement_event_id.as_deref().unwrap();

    let pane = list_job_transcript_window(&db, job, TranscriptWindow::Tail { limit: 20 })
        .await
        .unwrap();
    assert_eq!(pane.history_notice, None);
    let active = load_job_history(&db, job, HistoryMode::Active)
        .await
        .unwrap();
    for rows in [&pane.events, &active] {
        for id in ["opening-boundary", seed.as_str(), correction] {
            assert_eq!(
                rows.iter().filter(|event| event.id == id).count(),
                1,
                "{id}"
            );
        }
        assert!(!rows.iter().any(|event| event.id == original));
    }

    // The digest omits boundary prose and collapses seeds to markers. The
    // projection assertions distinguish the retained seed from the launch seed.
    let chat = read_batch_envelope(
        &orch,
        serde_json::json!(["cairn://p/p/1/1/builder/chat?messages=full"]),
    )
    .await;
    assert!(chat.text.contains(CORRECTED), "{}", chat.text);
    assert!(!chat.text.contains(TYPO), "{}", chat.text);
    let opening = read_batch_envelope(
        &orch,
        serde_json::json!(["cairn://p/p/1/1/builder/chat/turn/1"]),
    )
    .await;
    assert!(
        opening
            .text
            .contains("Session changed provider from previous-provider to claude"),
        "{}",
        opening.text
    );
    assert!(!opening.text.contains(TYPO), "{}", opening.text);
}

/// The host dies after the install transaction commits and before the installed
/// turn is admitted. The next boot leaves the pre-allocated run to its claim and
/// launches the installed turn exactly once: no rewind replay, no second
/// corrected event, no second operation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_after_install_before_admission_launches_the_installed_turn_once_on_boot() {
    let job = "edit-crash-installed";
    let (orch, db, prompts, _starts, _backend) =
        host_recording("replacement-crash-installed", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let (booted, _rebooted_backend, installed) =
        crash_after_install(orch, &db, &prompts, job).await;

    resume(&booted).await;
    assert_adopted_once(&db, &prompts, job, &installed).await;
    resume(&booted).await;
    assert_adopted_once(&db, &prompts, job, &installed).await;
}

/// Admission withdraws the installed turn's launch before any process exists
/// (here: a busy process took the successor session after the launch was
/// queued). The run exits, but the correction's turn stays pending instead of
/// being cancelled; its one automatic relaunch finds the session busy and
/// leaves it pending again, with nothing delivered. Once the session is free,
/// the next launch delivers the correction exactly once, with no second
/// corrected event.
///
/// The occupant arrives only after the launch is queued, as in production: a
/// same-session process the launch funnel finds first is its own to reuse or
/// (idle, on another model) to stop before launching, which is no concurrency.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_withdrawn_replacement_launch_keeps_the_correction_and_delivers_it_once_later() {
    let job = "edit-withdrawn";
    let (mut orch, db, prompts, _starts, _backend) =
        host_recording("replacement-withdrawn", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let request = edit_request(&orch, job, "k").await;
    crash_at(&mut orch, job, LifecyclePoint::Installed);
    assert!(replace(&orch, request).await.is_err());
    let installed = operations(&db, job).await.remove(0);
    let session = installed.new_session_id.clone().unwrap();
    let turn = installed.new_turn_id.clone().unwrap();
    let preallocated = installed.new_run_id.clone().unwrap();

    // The next host queues the correction's launch until readiness.
    let (booted, _rebooted_backend) =
        cairn_core::runs::queries::restart_resume_tests::reboot_in_recovery(&orch, prompts.clone());
    drop(orch);
    boot_sweep(&booted, chrono::Utc::now().timestamp() + 1).await;
    let (waker, job_id) = (booted.clone(), job.to_string());
    let queued = tokio::task::spawn_blocking(move || {
        cairn_core::execution::jobs::continue_job_impl(
            cairn_core::execution::jobs::WakeCause::Addressed,
            &waker,
            &job_id,
            None,
            None,
            None,
        )
    })
    .await
    .unwrap();
    assert!(queued.is_ok(), "{queued:?}");

    // A busy process takes the successor session while the launch waits.
    let mut occupant = RunHandle::test_handle(Some(&session), Some(job));
    occupant.begin_turn("occupant-turn");
    booted
        .process_state
        .register_process("occupant".into(), occupant)
        .unwrap();
    booted.mark_startup_recovery_ready();
    let promoter = booted.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::execution::jobs::promote_private_lanes_for_test(&promoter)
    })
    .await
    .unwrap();
    let withdrawn = prompts_with(&prompts, CORRECTED, 1).await;
    // Which launch carried it, should one have: every run of the job and every
    // admission decision, in creation order.
    let launches = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT r.id || ' ' || r.status || ' ' || COALESCE(r.exit_reason, '-') || ' ' ||
                                COALESCE(r.session_id, '-') || ' ' || COALESCE(a.state, 'no-admission') || ' ' ||
                                COALESCE(a.failure_detail, '-')
                           FROM runs r
                           LEFT JOIN runtime_admission_requests a ON a.launch_key = 'ordinary:' || r.id
                          WHERE r.job_id = 'edit-withdrawn' ORDER BY r.created_at, r.rowid",
                        (),
                    )
                    .await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push(row.get::<String>(0)?);
                }
                Ok(out)
            })
        })
        .await
        .unwrap();
    assert_eq!(
        occurrences(&withdrawn, CORRECTED),
        0,
        "no delivery while another process holds the session {session}: {launches:#?}"
    );
    assert_eq!(
        one_text(
            &db,
            "SELECT exit_reason FROM runs WHERE id = ?1",
            &preallocated
        )
        .await
        .as_deref(),
        Some("launch_superseded"),
        "admission withdrew the pre-allocated run"
    );
    assert_eq!(
        one_text(&db, "SELECT state FROM turns WHERE id = ?1", &turn)
            .await
            .as_deref(),
        Some("pending"),
        "the correction's turn is kept, not cancelled as launch_refused"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM runs WHERE session_id = ?1 AND status = 'starting'",
            &session,
        )
        .await,
        0,
        "the one automatic relaunch was withdrawn too, and nothing retries it"
    );

    booted.process_state.stop_and_remove("occupant");
    resume(&booted).await;
    assert_delivered_once(&db, &prompts, job, &installed).await;
}

/// A second edit is reserved while the first correction's launch waits in
/// admission. The promoter's final recheck finds the correction blocked by the
/// reservation: it withdraws the launch without delivering anything and keeps
/// the turn. The edit, whose captured launch is gone, fails with its draft, and
/// lifting its fence relaunches the kept correction: delivered exactly once,
/// with no second corrected event and nothing of the failed draft.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_correction_queued_behind_a_reserved_edit_is_withheld_then_delivered_once() {
    const AGAIN: &str = "fix the bug and the test";
    let job = "edit-queued-blocked";
    let (mut orch, db, prompts, _starts, _backend) =
        host_recording("replacement-queued-blocked", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let first = edit_request(&orch, job, "first").await;
    crash_at(&mut orch, job, LifecyclePoint::Installed);
    assert!(replace(&orch, first).await.is_err());
    let installed = operations(&db, job).await.remove(0);
    let turn = installed.new_turn_id.clone().unwrap();
    let preallocated = installed.new_run_id.clone().unwrap();

    // The next host queues the correction's launch until readiness.
    let (mut booted, _rebooted_backend) =
        cairn_core::runs::queries::restart_resume_tests::reboot_in_recovery(&orch, prompts.clone());
    drop(orch);
    boot_sweep(&booted, chrono::Utc::now().timestamp() + 1).await;
    // The restart pass waits for readiness; an addressed wake does not, and
    // its launch of the installed turn waits in admission instead.
    let (waker, job_id) = (booted.clone(), job.to_string());
    let queued = tokio::task::spawn_blocking(move || {
        cairn_core::execution::jobs::continue_job_impl(
            cairn_core::execution::jobs::WakeCause::Addressed,
            &waker,
            &job_id,
            None,
            None,
            None,
        )
    })
    .await
    .unwrap();
    assert!(queued.is_ok(), "{queued:?}");
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM runtime_admission_requests WHERE launch_key = 'ordinary:' || ?1 AND state = 'queued'",
            &preallocated,
        )
        .await,
        1,
        "the correction's launch waits in admission"
    );
    assert_eq!(occurrences(&prompts.lock().unwrap(), CORRECTED), 0);

    // Edit the correction again; promotion runs inside the reservation.
    let (reader, job_id) = (booted.clone(), job.to_string());
    let editable = tokio::task::spawn_blocking(move || {
        cairn_core::messages::replacement::get_editable_operator_delivery(
            &reader,
            &job_id,
            &actor(),
        )
    })
    .await
    .unwrap()
    .unwrap()
    .expect("the correction is the latest operator message");
    let second = cairn_core::messages::replacement::ReplaceRequest {
        actor: actor(),
        job_id: job.into(),
        delivery_id: editable.delivery_id,
        expected_revision: editable.current_revision,
        expected_history_revision: editable.history_revision,
        idempotency_key: "second".into(),
        source: AGAIN.into(),
    };
    let promoter = booted.clone();
    hook(&mut booted, job, LifecyclePoint::Reserved, move || {
        promoter.mark_startup_recovery_ready();
        cairn_core::execution::jobs::promote_private_lanes_for_test(&promoter);
    });
    let outcome = replace(&booted, second).await.unwrap().unwrap();

    assert_eq!(outcome.stage, ReplacementStage::Failed, "{outcome:?}");
    assert_eq!(
        outcome.draft.as_deref(),
        Some(AGAIN),
        "the draft is returned"
    );
    assert_eq!(
        one_text(
            &db,
            "SELECT state || ':' || COALESCE(failure_detail, '') FROM runtime_admission_requests WHERE launch_key = 'ordinary:' || ?1",
            &preallocated,
        )
        .await
        .as_deref(),
        Some("cancelled:an edit is reserved on this job"),
        "the reservation withheld the queued correction"
    );
    let delivered = prompts_with(&prompts, CORRECTED, 1).await;
    assert_eq!(occurrences(&delivered, CORRECTED), 1, "{delivered:#?}");
    assert_eq!(
        occurrences(&delivered, AGAIN),
        0,
        "the failed draft is never sent"
    );
    assert_eq!(occurrences(&delivered, TYPO), 0);
    assert_ne!(
        one_text(&db, "SELECT state FROM turns WHERE id = ?1", &turn)
            .await
            .as_deref(),
        Some("pending"),
        "the kept correction was launched"
    );
    assert_eq!(user_events_with(&db, job, CORRECTED).await, 1);
    assert_eq!(user_events_with(&db, job, AGAIN).await, 0);
    // Both operations can share a creation second, so their journal order is
    // not asserted: one installed correction and one failed edit.
    let stages: Vec<_> = operations(&db, job)
        .await
        .into_iter()
        .map(|operation| operation.stage)
        .collect();
    assert_eq!(stages.len(), 2, "{stages:?}");
    assert!(
        stages.contains(&ReplacementStage::Installed) && stages.contains(&ReplacementStage::Failed),
        "{stages:?}"
    );
}

/// A second edit's text. It shares no words with the typo or the first
/// correction, so every count tells the three apart.
const SUPERSEDING: &str = "revert the parser change instead";

/// The installed operation `outcome` names.
async fn operation_of(
    db: &cairn_core::internal::storage::LocalDb,
    job: &str,
    outcome: &cairn_core::messages::replacement::ReplaceOutcome,
) -> cairn_db::storage::message_replacements::ReplacementOperation {
    let id = outcome.operation_id.as_deref().expect("an operation");
    operations(db, job)
        .await
        .into_iter()
        .find(|operation| operation.id == id)
        .expect("the outcome's operation is journaled")
}

/// A second installed edit supersedes the first correction, whether that one
/// was already running or still waiting in admission: the newest is the only
/// correction ever delivered after it. The first correction's queued launch
/// never escapes at readiness, and a restart that cuts the newest off before
/// any answer recovers it alone, never the correction it replaced.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_installed_edit_supersedes_the_first_and_only_the_newest_is_recovered() {
    let job = "edit-supersede-running";
    let (orch, db, prompts, _starts, _backend) =
        host_recording("replacement-supersede-running", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let first = edit_request(&orch, job, "first").await;
    let first = replace(&orch, first).await.unwrap().unwrap();
    assert_eq!(first.stage, ReplacementStage::Installed, "{first:?}");
    let running = prompts_with(&prompts, CORRECTED, 1).await;
    assert_eq!(occurrences(&running, CORRECTED), 1, "{running:#?}");
    let second = correction_control_edit(&orch, job, "second", CORRECTED, SUPERSEDING).await;
    let outcome = replace(&orch, second).await.unwrap().unwrap();
    assert_eq!(outcome.stage, ReplacementStage::Installed, "{outcome:?}");
    let delivered = prompts_with(&prompts, SUPERSEDING, 1).await;
    assert_eq!(occurrences(&delivered, SUPERSEDING), 1, "{delivered:#?}");
    assert_eq!(
        occurrences(&delivered, CORRECTED),
        1,
        "the superseded correction is never sent again: {delivered:#?}"
    );
    assert_eq!(occurrences(&delivered, TYPO), 0);
    let newest = operation_of(&db, job, &outcome).await;
    let (_restarted, _restarted_backend, prompts, starts, _) = crash_and_restart(orch, 0).await;
    assert_newest_recovered_once(
        &db,
        &prompts,
        &starts,
        job,
        NewestRecovery {
            operation: &newest,
            text: SUPERSEDING,
            superseded: &[CORRECTED, TYPO],
            installed: 2,
        },
    )
    .await;

    let job = "edit-supersede-queued";
    let (orch, db, prompts, _starts, _backend) =
        host_recording("replacement-supersede-queued", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let (booted, _booted_backend, first) =
        correction_control_queued(orch, &db, &prompts, job).await;
    let second = correction_control_edit(&booted, job, "second", CORRECTED, SUPERSEDING).await;
    let outcome = replace(&booted, second).await.unwrap().unwrap();
    assert_eq!(outcome.stage, ReplacementStage::Installed, "{outcome:?}");
    correction_control_ready(&booted).await;
    let delivered = prompts_with(&prompts, SUPERSEDING, 1).await;
    assert_eq!(delivered.len(), 1, "{delivered:#?}");
    assert_eq!(occurrences(&delivered, SUPERSEDING), 1);
    assert_eq!(
        occurrences(&delivered, CORRECTED),
        0,
        "the superseded correction's queued launch never escapes: {delivered:#?}"
    );
    assert_eq!(occurrences(&delivered, TYPO), 0);
    assert_eq!(
        one_text(
            &db,
            "SELECT state FROM runtime_admission_requests WHERE launch_key = 'ordinary:' || ?1",
            first.new_run_id.as_deref().unwrap(),
        )
        .await
        .as_deref(),
        Some("cancelled")
    );
    let newest = operation_of(&db, job, &outcome).await;
    let (_restarted, _restarted_backend, prompts, starts, _) = crash_and_restart(booted, 0).await;
    assert_newest_recovered_once(
        &db,
        &prompts,
        &starts,
        job,
        NewestRecovery {
            operation: &newest,
            text: SUPERSEDING,
            superseded: &[CORRECTED, TYPO],
            installed: 2,
        },
    )
    .await;
}

/// An operator Stop while the correction's launch waits in admission ends the
/// correction for good: readiness promotes nothing of it, and the next restart
/// neither recovers it nor resumes the job. The corrected bubble stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_of_a_queued_correction_holds_through_readiness_and_restart() {
    let job = "edit-queued-stopped";
    let (orch, db, prompts, _starts, _backend) =
        host_recording("replacement-queued-stopped", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let (booted, _booted_backend, installed) =
        correction_control_queued(orch, &db, &prompts, job).await;

    operator_stop(&booted, job).await;
    assert_eq!(
        correction_control_queued_launches(&db, job).await,
        0,
        "the Stop withdrew the queued launch"
    );
    assert_eq!(
        one_text(
            &db,
            "SELECT state FROM turns WHERE id = ?1",
            installed.new_turn_id.as_deref().unwrap(),
        )
        .await
        .as_deref(),
        Some("cancelled")
    );
    correction_control_ready(&booted).await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(
        prompts.lock().unwrap().is_empty(),
        "readiness promotes nothing of a stopped correction"
    );

    let (_restarted, _restarted_backend, prompts, _starts, summary) =
        crash_and_restart(booted, 0).await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(
        prompts.lock().unwrap().is_empty(),
        "the restart launches nothing over a Stop: {summary:?}"
    );
    assert_eq!(recovery_turns(&db, job).await, 0);
    assert_eq!(
        user_events_with(&db, job, CORRECTED).await,
        1,
        "the corrected bubble stays"
    );
    let stages: Vec<_> = operations(&db, job)
        .await
        .into_iter()
        .map(|operation| operation.stage)
        .collect();
    assert_eq!(stages, vec![ReplacementStage::Installed]);
}

/// `prompt` is a complete fresh context: each of `ordered` exactly once, in
/// that order, and none of the abandoned exchange.
fn assert_effective_context(prompt: &str, ordered: &[&str]) {
    let mut from = 0;
    for text in ordered {
        assert_eq!(prompt.matches(text).count(), 1, "{text} once in: {prompt}");
        let at = prompt.find(text).unwrap();
        assert!(at >= from, "{text} out of order in: {prompt}");
        from = at + text.len();
    }
    assert!(!prompt.contains(TYPO), "the typo never returns: {prompt}");
    assert!(
        !prompt.contains(ABANDONED_ANSWER),
        "nor the abandoned answer: {prompt}"
    );
}

const LATER: &str = "and add a regression test";

/// The correction's launch is cut off before its provider received anything,
/// with the provider's handle claimed as Claude claims it on start. The next
/// host, still inside startup recovery, takes an operator send before its
/// restart pass runs; the send is held, then readiness promotes it. That
/// host's provider swallows its first `swallowed_starts` starts. Returns the
/// host, its backend guard and starts, and the installed operation.
async fn later_send_in_the_recovery_window(
    name: &str,
    job: &str,
    swallowed_starts: usize,
) -> (
    cairn_core::internal::orchestrator::Orchestrator,
    std::sync::Arc<cairn_core::internal::storage::LocalDb>,
    impl Sized,
    Recorded<String>,
    Recorded<cairn_core::SessionStart>,
    cairn_db::storage::message_replacements::ReplacementOperation,
) {
    let (orch, db, _prompts, _starts, _backend) = host_recording(name, false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let (running, _running_backend, installed) = crash_after_install_running(orch, &db, job).await;
    db.execute(
        "UPDATE sessions SET backend_id = 'claimed-' || id WHERE id = ?1",
        (installed.new_session_id.clone().unwrap(),),
    )
    .await
    .unwrap();
    let prompts = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let (booted, backend, starts) =
        cairn_core::runs::queries::restart_resume_tests::reboot_in_recovery_recording(
            &running,
            prompts.clone(),
            swallowed_starts,
        );
    drop(running);
    boot_sweep(&booted, chrono::Utc::now().timestamp() + 1).await;
    let sent = correction_control_send(&booted, job, LATER).await;
    assert!(sent.is_ok(), "the send is accepted and held: {sent:?}");
    assert!(
        prompts.lock().unwrap().is_empty(),
        "nothing before readiness"
    );
    correction_control_ready(&booted).await;
    (booted, db, backend, prompts, starts, installed)
}

/// Operator input sent after the correction's launch was cut off before its
/// provider received anything, and delivered in its own ordinary turn before
/// the restart pass ran, moves history past the correction: the pass stands
/// down and no recovery turn is created. No model answered on the context the
/// correction was installed into, so the send must not resume it: it starts
/// fresh from active history, the safe prefix, the correction once, then the
/// later input, with none of the abandoned exchange and no second bubble.
/// That fresh context is unproven too until a model answers on it: a crash
/// after it was sent, or before its input reached the provider, rebuilds the
/// same context on the next restart and resends nothing as new input.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn later_input_delivered_in_its_own_turn_ends_recovery_of_the_correction() {
    let job = "edit-later-delivered";
    let (booted, db, _booted_backend, prompts, starts, installed) =
        later_send_in_the_recovery_window("replacement-later-delivered", job, 0).await;
    let delivered = prompts_with(&prompts, LATER, 1).await;
    assert_eq!(delivered.len(), 1, "{delivered:#?}");
    assert!(
        !any_native_resume(&starts),
        "a conversation whose only input was lost is never resumed: {:?}",
        starts.lock().unwrap()
    );
    assert_effective_context(&delivered[0], &[FIRST_REQUEST, CORRECTED, LATER]);
    let summary = resume(&booted).await;
    assert_eq!(
        summary.admitted, 0,
        "the boot pass stands down: {summary:?}"
    );
    assert_eq!(recovery_turns(&db, job).await, 0);
    assert_eq!(
        count(
            &db,
            &format!(
                "SELECT COUNT(*) FROM events WHERE turn_id = ?1 AND event_type = 'user' AND data LIKE '%{LATER}%'"
            ),
            installed.new_turn_id.as_deref().unwrap(),
        )
        .await,
        0,
        "the later input has its own turn, outside the correction's chain"
    );
    assert_eq!(user_events_with(&db, job, LATER).await, 1);
    let fresh_run = one_text(
        &db,
        &format!(
            "SELECT e.run_id FROM events e JOIN runs r ON r.id = e.run_id
              WHERE r.job_id = ?1 AND e.event_type = 'user' AND e.data LIKE '%{LATER}%'"
        ),
        job,
    )
    .await
    .expect("the run that delivered the later input");
    assert_opening_batch_shares_run_stamp(&db, &fresh_run, Some(LATER)).await;

    let (restarted, _restarted_backend, prompts, starts, summary) =
        crash_and_restart(booted, 0).await;
    assert_eq!(summary.admitted, 1, "{summary:?}");
    let resumed = prompts_with(&prompts, "", 1).await;
    assert_eq!(resumed.len(), 1, "{resumed:#?}");
    assert!(!any_native_resume(&starts), "no model answered yet");
    assert_effective_context(&resumed[0], &[FIRST_REQUEST, CORRECTED, LATER]);
    assert_eq!(recovery_turns(&db, job).await, 0);
    assert_eq!(user_events_with(&db, job, CORRECTED).await, 1);
    assert_eq!(user_events_with(&db, job, LATER).await, 1);
    assert_eq!(operations(&db, job).await.len(), 1);

    // The operator's resume from digest rebuilds through the same safe
    // history, never a generic seed of live state.
    operator_stop(&restarted, job).await;
    let forced = correction_control_digest_resume(&restarted, job).await;
    assert!(forced.is_ok(), "{forced:?}");
    assert_opening_batch_shares_run_stamp(&db, forced.as_deref().unwrap(), None).await;
    let rebuilt = prompts_with(&prompts, "", 2).await;
    assert_eq!(rebuilt.len(), 2, "{rebuilt:#?}");
    assert!(
        !any_native_resume(&starts),
        "no model answered on the rebuilt context either"
    );
    assert_effective_context(&rebuilt[1], &[FIRST_REQUEST, CORRECTED, LATER]);
    assert_eq!(user_events_with(&db, job, CORRECTED).await, 1);
    assert_eq!(user_events_with(&db, job, LATER).await, 1);

    // The fresh later start itself dies before its input reaches the provider.
    let job = "edit-later-swallowed";
    let (booted, db, _booted_backend, prompts, _starts, _installed) =
        later_send_in_the_recovery_window("replacement-later-swallowed", job, 1).await;
    for _ in 0..500 {
        if user_events_with(&db, job, LATER).await == 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(user_events_with(&db, job, LATER).await, 1);
    assert!(
        prompts.lock().unwrap().is_empty(),
        "the provider received nothing"
    );
    let (_restarted, _restarted_backend, prompts, starts, summary) =
        crash_and_restart(booted, 0).await;
    assert_eq!(summary.admitted, 1, "{summary:?}");
    let rebuilt = prompts_with(&prompts, "", 1).await;
    assert_eq!(rebuilt.len(), 1, "{rebuilt:#?}");
    assert!(
        !any_native_resume(&starts),
        "a conversation whose input was lost is never resumed"
    );
    assert_effective_context(&rebuilt[0], &[FIRST_REQUEST, CORRECTED, LATER]);
    assert_eq!(recovery_turns(&db, job).await, 0);
    assert_eq!(user_events_with(&db, job, CORRECTED).await, 1);
    assert_eq!(
        user_events_with(&db, job, LATER).await,
        1,
        "no second bubble"
    );
    assert_eq!(operations(&db, job).await.len(), 1);
}

/// Wakes without restart authority, an Addressed nudge and a System notice,
/// never replay or duplicate a correction cut off before any answer. Arriving
/// inside startup recovery, before the restart pass (which follows
/// readiness), they hold one ordinary launch between them and gain no restart
/// authority; readiness sends that launch, which carries the correction once,
/// fresh, and the restart pass then admits nothing more. Arriving while that
/// run serves, they attach to it or are refused, and nothing is sent again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wakes_during_and_after_a_recovery_never_replay_or_duplicate_the_correction() {
    const TURNS: &str = "SELECT COUNT(*) FROM turns WHERE job_id = ?1";
    let job = "edit-recover-woken";
    let (orch, db, _prompts, _starts, _backend) =
        host_recording("replacement-recover-woken", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let (running, _running_backend, installed) = crash_after_install_running(orch, &db, job).await;
    let prompts = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let (recovering, _recovering_backend) =
        cairn_core::runs::queries::restart_resume_tests::reboot_in_recovery(
            &running,
            prompts.clone(),
        );
    drop(running);
    boot_sweep(&recovering, chrono::Utc::now().timestamp() + 1).await;
    let turns = count(&db, TURNS, job).await;

    let held = correction_control_wakes(&recovering, job).await;
    let again = correction_control_wakes(&recovering, job).await;
    assert_eq!(
        correction_control_queued_launches(&db, job).await,
        1,
        "the wakes hold one launch between them: {held:?} {again:?}"
    );
    assert_eq!(
        count(&db, TURNS, job).await,
        turns + 1,
        "and one turn: {held:?} {again:?}"
    );
    assert_eq!(
        recovery_turns(&db, job).await,
        0,
        "no wake recovers the correction"
    );
    assert!(prompts.lock().unwrap().is_empty());

    // The runner's order: readiness, then the restart pass.
    correction_control_ready(&recovering).await;
    let summary = resume(&recovering).await;
    let delivered = prompts_with(&prompts, CORRECTED, 1).await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(
        prompts.lock().unwrap().len(),
        1,
        "{delivered:#?} after {held:?} {again:?}"
    );
    assert_eq!(summary.admitted, 0, "{summary:?}");
    assert_eq!(occurrences(&delivered, CORRECTED), 1);
    assert_eq!(occurrences(&delivered, TYPO), 0);
    assert_eq!(occurrences(&delivered, ABANDONED_ANSWER), 0);
    assert_eq!(
        occurrences(&delivered, FIRST_REQUEST),
        1,
        "fresh from the safe prefix: {delivered:#?}"
    );
    assert_eq!(recovery_turns(&db, job).await, 0);
    assert_ne!(
        one_text(
            &db,
            "SELECT current_session_id FROM jobs WHERE id = ?1",
            job
        )
        .await,
        installed.new_session_id,
        "the recovery rotated onto a fresh session"
    );
    let turns = count(&db, TURNS, job).await;

    let serving = correction_control_wakes(&recovering, job).await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(
        prompts.lock().unwrap().len(),
        1,
        "nothing is sent again: {serving:?}"
    );
    assert_eq!(count(&db, TURNS, job).await, turns, "{serving:?}");
    assert_eq!(recovery_turns(&db, job).await, 0);
    assert_eq!(user_events_with(&db, job, CORRECTED).await, 1);
    assert_eq!(operations(&db, job).await.len(), 1);
}

/// The host dies after the correction's launch is running and its provider
/// process exists, before that process received any input. The successor
/// session's provider handle is already claimed, and its run holds only rows
/// that prove nothing reached the model (host-written results and errors, an
/// API error, a subagent's message); the typo's own run still holds the
/// abandoned answer. The restart pass recovers the correction on a fresh
/// conversation, once. The host then dies again after that recovery's
/// rotation committed and its prompt was sent, with no answer: whether it
/// arrived is unknown, so the next restart recovers it again the same way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_correction_cut_off_before_any_answer_is_recovered_fresh_after_each_restart() {
    let job = "edit-recover-twice";
    let (orch, db, _prompts, _starts, _backend) =
        host_recording("replacement-recover-twice", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let (running, _running_backend, installed) = crash_after_install_running(orch, &db, job).await;
    let installed_session = installed.new_session_id.clone().unwrap();
    db.execute(
        "UPDATE sessions SET backend_id = 'claimed-' || id WHERE id = ?1",
        (installed_session.clone(),),
    )
    .await
    .unwrap();
    host_only_rows(&db, installed.new_run_id.as_deref().unwrap()).await;

    let (recovering, _recovering_backend, prompts, starts, _) = crash_and_restart(running, 0).await;
    let first_run = assert_recovered_once(&db, &prompts, &starts, job, &[&installed_session]).await;
    let first_session = one_text(&db, "SELECT session_id FROM runs WHERE id = ?1", &first_run)
        .await
        .unwrap();
    host_only_rows(&db, &first_run).await;
    // Every turn of the job in one second, and the earlier sessions' turns
    // carrying higher sequences than the recovery turn on its fresh session:
    // the restart still resumes the job's canonical head, never an ancestor
    // that timestamps or session-local sequences would put first.
    db.execute(
        "UPDATE turns
            SET created_at = (SELECT MAX(created_at) FROM turns WHERE job_id = ?1),
                sequence = sequence + CASE WHEN session_id = ?2 THEN 0 ELSE 100 END
          WHERE job_id = ?1",
        (job.to_string(), first_session.clone()),
    )
    .await
    .unwrap();

    let (_again, _again_backend, prompts, starts, _) = crash_and_restart(recovering, 0).await;
    assert_recovered_once(
        &db,
        &prompts,
        &starts,
        job,
        &[&installed_session, &first_session],
    )
    .await;
    assert_eq!(recovery_turns(&db, job).await, 2);
}

/// A model answer on a run of the chain is the one proof the correction
/// reached the provider, on the run installation launched and equally on the
/// second recovered run: the restart then continues that conversation
/// ordinarily and never sends the correction again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_model_answer_on_the_installed_or_a_recovered_run_ends_recovery() {
    let job = "edit-answered-installed";
    let (orch, db, _prompts, _starts, _backend) =
        host_recording("replacement-answered-installed", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let (running, _running_backend, installed) = crash_after_install_running(orch, &db, job).await;
    model_answer(&db, installed.new_run_id.as_deref().unwrap()).await;
    let (_resumed, _resumed_backend, prompts, starts, summary) =
        crash_and_restart(running, 0).await;
    assert_eq!(summary.admitted, 1, "{summary:?}");
    let resumed = prompts_with(&prompts, "", 1).await;
    assert_eq!(occurrences(&resumed, CORRECTED), 0, "{resumed:#?}");
    assert!(
        any_native_resume(&starts),
        "the answered conversation continues"
    );
    assert_eq!(recovery_turns(&db, job).await, 0);
    assert_eq!(
        one_text(
            &db,
            "SELECT current_session_id FROM jobs WHERE id = ?1",
            job
        )
        .await
        .as_deref(),
        installed.new_session_id.as_deref()
    );

    let job = "edit-answered-recovered";
    let (orch, db, _prompts, _starts, _backend) =
        host_recording("replacement-answered-recovered", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let (running, _running_backend, installed) = crash_after_install_running(orch, &db, job).await;
    let installed_session = installed.new_session_id.clone().unwrap();
    let (recovering, _recovering_backend, prompts, starts, _) = crash_and_restart(running, 0).await;
    let first_run = assert_recovered_once(&db, &prompts, &starts, job, &[&installed_session]).await;
    let first_session = one_text(&db, "SELECT session_id FROM runs WHERE id = ?1", &first_run)
        .await
        .unwrap();
    let (again, _again_backend, prompts, starts, _) = crash_and_restart(recovering, 0).await;
    let second_run = assert_recovered_once(
        &db,
        &prompts,
        &starts,
        job,
        &[&installed_session, &first_session],
    )
    .await;
    model_answer(&db, &second_run).await;
    let (_resumed, _resumed_backend, prompts, starts, summary) = crash_and_restart(again, 0).await;
    assert_eq!(summary.admitted, 1, "{summary:?}");
    let resumed = prompts_with(&prompts, "", 1).await;
    assert_eq!(occurrences(&resumed, CORRECTED), 0, "{resumed:#?}");
    assert!(
        any_native_resume(&starts),
        "the answered conversation continues"
    );
    assert_eq!(recovery_turns(&db, job).await, 2);
}

/// Operator input queued behind the interrupted correction travels after it in
/// the recovered launch, under its own event, while the correction keeps its
/// one event from installation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_input_rides_after_the_recovered_correction_with_its_own_event() {
    const LATER: &str = "and add a regression test";
    let job = "edit-recover-queued";
    let (orch, db, _prompts, _starts, _backend) =
        host_recording("replacement-recover-queued", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let (running, _running_backend, installed) = crash_after_install_running(orch, &db, job).await;
    queue_operator_message(&running, job, LATER).await;

    let (_recovering, _recovering_backend, prompts, starts, _) =
        crash_and_restart(running, 0).await;
    assert_recovered_once(
        &db,
        &prompts,
        &starts,
        job,
        &[installed.new_session_id.as_deref().unwrap()],
    )
    .await;
    let prompt = prompts.lock().unwrap()[0].clone();
    let (corrected, later) = (prompt.find(CORRECTED).unwrap(), prompt.find(LATER));
    assert!(
        later.is_some_and(|later| later > corrected),
        "the queued input follows the correction: {prompt}"
    );
    assert_eq!(user_events_with(&db, job, LATER).await, 1);
    assert_eq!(user_events_with(&db, job, CORRECTED).await, 1);
}

/// The host dies twice inside the recovery itself. First the restart pass
/// commits the correction-recovery turn and dies before its launch rotates the
/// session: the turn is left pending, unbound, on the installed session, and
/// the rotation that would adopt it refuses to adopt anything but the job's
/// pending head, rolling back whole. The next boot's recovery launch then dies
/// after its process spawned and before any input was written. Each link is an
/// unanswered interruption, so the boot after that still owes the correction
/// and delivers it exactly once, fresh, from the safe prefix.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recovery_cut_before_its_rotation_or_its_input_is_recovered_once_later() {
    let job = "edit-recover-cut";
    let (orch, db, _prompts, _starts, _backend) =
        host_recording("replacement-recover-cut", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let (running, _running_backend, installed) = crash_after_install_running(orch, &db, job).await;
    let installed_session = installed.new_session_id.clone().unwrap();
    let installed_turn = installed.new_turn_id.clone().unwrap();

    let (cut, _cut_backend, unrotated) =
        recovery_control_crash_after_recovery_turn(running, &db, job).await;
    recovery_control_assert_adoption_rolls_back(&db, job, &installed_turn).await;

    let (swallowed, _swallowed_backend, swallowed_session) =
        recovery_control_restart_swallowing(cut, &db, job).await;
    assert_eq!(
        one_text(
            &db,
            "SELECT state || '/' || end_reason || '/' || session_id FROM turns WHERE id = ?1",
            &unrotated
        )
        .await,
        Some(format!("cancelled/orphaned_pending/{installed_session}")),
        "the unrotated recovery turn was swept, never launched"
    );

    let (_recovered, _recovered_backend, prompts, starts, summary) =
        crash_and_restart(swallowed, 0).await;
    assert_eq!(summary.admitted, 1, "{summary:?}");
    assert_recovered_once(
        &db,
        &prompts,
        &starts,
        job,
        &[&installed_session, &swallowed_session],
    )
    .await;
    assert_eq!(recovery_turns(&db, job).await, 3);
}

/// The provider refuses the recovery launch's start. That is an ordinary
/// failed launch: the recovery turn fails visibly on its run, the corrected
/// message keeps its one event, and nothing retries it, not even the next
/// boot. The operator resends through the ordinary surfaces.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_recovery_launch_fails_visibly_and_is_never_retried() {
    let job = "edit-recover-refused";
    let (orch, db, _prompts, _starts, _backend) =
        host_recording("replacement-recover-refused", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let (running, _running_backend, _installed) = crash_after_install_running(orch, &db, job).await;
    let (refused, _refused_backend, prompts, _starts, _) = crash_and_restart(running, 1).await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(occurrences(&prompts.lock().unwrap(), CORRECTED), 0);
    let [recovery, state, _, run, _] = recovery_control_newest(&db, job)
        .await
        .expect("the restart created a correction-recovery turn");
    assert_eq!(state, "failed", "the refused start failed its turn");
    assert_ne!(run, "-", "the failure stays on the run that was refused");
    assert!(
        one_text(
            &db,
            "SELECT failure_reason FROM turns WHERE id = ?1",
            &recovery
        )
        .await
        .is_some(),
        "the failure is visible"
    );
    assert_eq!(
        one_text(&db, "SELECT current_turn_id FROM jobs WHERE id = ?1", job)
            .await
            .as_deref(),
        Some(recovery.as_str()),
        "the failed recovery turn is the job's head"
    );
    assert_eq!(
        user_events_with(&db, job, CORRECTED).await,
        1,
        "one corrected bubble"
    );

    let (_again, _again_backend, prompts, _starts, summary) = crash_and_restart(refused, 0).await;
    assert_eq!(summary.admitted, 0, "{summary:?}");
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(
        prompts.lock().unwrap().is_empty(),
        "no automatic retry after the next boot"
    );
    assert_eq!(recovery_turns(&db, job).await, 1);
    assert_eq!(user_events_with(&db, job, CORRECTED).await, 1);
}

/// What ends or bounds a recovery. An operator Stop of the running correction
/// ends the chain: the restart sends nothing of it again. The walk visits at
/// most `CORRECTION_CHAIN_LIMIT` turns, the installed one included: one link
/// fewer still binds the correction, and a chain past the bound, or one that
/// cycles, is an error. The restart over the overlong chain is refused
/// visibly, before creating any turn, so nothing continues ordinarily over a
/// conversation that may hold the correction, and the obligation is left
/// exactly as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_ends_recovery_and_an_overlong_chain_is_refused_before_any_turn() {
    let job = "edit-recover-stopped";
    let (orch, db, _prompts, _starts, _backend) =
        host_recording("replacement-recover-stopped", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let (running, _running_backend, _installed) = crash_after_install_running(orch, &db, job).await;
    operator_stop(&running, job).await;
    let (_restarted, _restarted_backend, prompts, _starts, _) = crash_and_restart(running, 0).await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(occurrences(&prompts.lock().unwrap(), CORRECTED), 0);
    assert_eq!(recovery_turns(&db, job).await, 0);

    let job = "edit-recover-overlong";
    let (orch, db, _prompts, _starts, _backend) =
        host_recording("replacement-recover-overlong", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let (running, _running_backend, installed) = crash_after_install_running(orch, &db, job).await;
    let turn = installed.new_turn_id.clone().unwrap();
    // The sweep interrupts the running installed turn `host_restart` before
    // the links are built on it; the restart pass then runs with no second
    // sweep.
    let (swept, _swept_backend, prompts) = recovery_control_reboot_swept(running).await;
    assert_eq!(
        one_text(
            &db,
            "SELECT state || '/' || end_reason FROM turns WHERE id = ?1",
            &turn
        )
        .await
        .as_deref(),
        Some("interrupted/host_restart")
    );
    const LIMIT: usize = cairn_db::storage::message_replacements::CORRECTION_CHAIN_LIMIT;
    let links = recovery_control_interrupted_links(&db, job, &turn, LIMIT).await;
    assert_eq!(
        recovery_control_restart_binding(&db, job, &links[LIMIT - 2]).await,
        Ok("current"),
        "the walk reaching the installed turn on its last visit binds it"
    );
    let overlong = recovery_control_restart_binding(&db, job, &links[LIMIT - 1]).await;
    assert!(
        overlong
            .as_ref()
            .is_err_and(|error| error.contains("exceeds")),
        "{overlong:?}"
    );

    // Everything the refusal must leave as it was.
    const OBLIGATION: &str = "SELECT
        (SELECT COUNT(*) FROM turns WHERE job_id = ?1) || '|' ||
        (SELECT group_concat(id || ':' || state || ':' || COALESCE(end_reason, '-') || ':' || COALESCE(run_id, '-') || ':' || COALESCE(predecessor_id, '-'), ',')
           FROM turns WHERE job_id = ?1) || '|' ||
        (SELECT current_turn_id || ':' || current_session_id FROM jobs WHERE id = ?1) || '|' ||
        (SELECT group_concat(id || ':' || stage, ',') FROM message_replacements WHERE job_id = ?1)";
    let before = one_text(&db, OBLIGATION, job).await;
    let summary = resume(&swept).await;
    assert_eq!(summary.refused, 1, "{summary:?}");
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(prompts.lock().unwrap().is_empty());
    assert_eq!(
        one_text(&db, OBLIGATION, job).await,
        before,
        "no turn is created, settled or rebound past the bound"
    );
    assert_eq!(
        recovery_control_restart_binding(&db, job, &links[LIMIT - 2]).await,
        Ok("current"),
        "the refusal consumed nothing of the correction"
    );

    // A predecessor cycle fails the walk the same way instead of looping.
    db.execute(
        "UPDATE turns SET predecessor_id = ?1 WHERE id = ?2",
        (links[1].clone(), links[0].clone()),
    )
    .await
    .unwrap();
    let cycle = recovery_control_restart_binding(&db, job, &links[1]).await;
    assert!(
        cycle.as_ref().is_err_and(|error| error.contains("cycle")),
        "{cycle:?}"
    );
}

/// A correction installed just before a crash stays pending while the next
/// host is still inside startup recovery, with no edit in flight: the restart
/// pass admits nothing before readiness, and the pass that follows readiness
/// delivers it exactly once on the run installation pre-allocated.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_correction_held_until_readiness_is_delivered_once_on_its_run() {
    let job = "edit-held-ready";
    let (mut orch, db, prompts, _starts, _backend) =
        host_recording("replacement-held-ready", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let request = edit_request(&orch, job, "k").await;
    crash_at(&mut orch, job, LifecyclePoint::Installed);
    assert!(replace(&orch, request).await.is_err());
    let installed = operations(&db, job).await.remove(0);
    let preallocated = installed.new_run_id.clone().unwrap();

    let (booted, _rebooted_backend) =
        cairn_core::runs::queries::restart_resume_tests::reboot_in_recovery(&orch, prompts.clone());
    drop(orch);
    boot_sweep(&booted, chrono::Utc::now().timestamp() + 1).await;
    // The restart pass launches nothing before readiness: a resumed agent calls
    // back through the gateway readiness opens.
    resume(&booted).await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM runtime_admission_requests WHERE launch_key = 'ordinary:' || ?1",
            &preallocated,
        )
        .await,
        0,
        "nothing is admitted inside startup recovery"
    );
    assert!(
        prompts.lock().unwrap().is_empty(),
        "nothing before readiness"
    );
    assert_eq!(
        one_text(
            &db,
            "SELECT state FROM turns WHERE id = ?1",
            installed.new_turn_id.as_deref().unwrap()
        )
        .await
        .as_deref(),
        Some("pending")
    );

    // The runner's order: readiness, then the restart pass.
    correction_control_ready(&booted).await;
    resume(&booted).await;
    assert_adopted_once(&db, &prompts, job, &installed).await;
}

/// A thread's opening reaches a session that has never run on the launch itself,
/// not a push, and its carrying `user` event records the operator's delivery.
/// The opening is then editable and replaced cold from an empty prefix: the
/// successor carries the correction once, and neither the original text nor the
/// abandoned answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_thread_opening_launched_without_a_run_is_editable_and_replaced_cold() {
    let job = "edit-opening";
    let (orch, db, prompts, starts, _backend) = host_recording("replacement-opening", false).await;
    let message = opening_delivered(&orch, &db, job, true, "").await;
    let delivery = cairn_db::operator_deliveries::latest(&db, job)
        .await
        .unwrap()
        .expect("the opening's launch records its delivery");
    assert_eq!(delivery.id, message);
    assert_eq!(
        user_events_with(&db, job, TYPO).await,
        1,
        "one carrying event"
    );
    assert_eq!(
        occurrences(&prompts_with(&prompts, TYPO, 1).await, TYPO),
        1,
        "the opening reached the provider once"
    );
    opening_answered(&orch, &db, &delivery).await;

    let request = edit_request(&orch, job, "k").await;
    let outcome = replace(&orch, request).await.unwrap().unwrap();
    assert_eq!(outcome.stage, ReplacementStage::Installed, "{outcome:?}");
    let installed = operations(&db, job).await.remove(0);
    let continuation: serde_json::Value =
        serde_json::from_str(installed.continuation.as_deref().unwrap()).unwrap();
    assert_eq!(continuation["kind"], "cold", "{continuation}");
    let opening_turn = one_text(
        &db,
        "SELECT group_concat(sequence || ':' || event_type || ':' || COALESCE(json_extract(data, '$.content'), ''), ' | ')
           FROM (SELECT * FROM events WHERE turn_id = ?1 ORDER BY sequence)",
        delivery.turn_id.as_deref().unwrap(),
    )
    .await;
    assert_eq!(
        continuation["reason"], "first_message",
        "{continuation}; the opening's turn: {opening_turn:?}"
    );
    let seed = continuation["seed"].as_str().unwrap();
    assert!(
        seed.contains("_No conversation preceded the replaced message._"),
        "{seed}"
    );
    assert!(
        !seed.contains(TYPO) && !seed.contains(ABANDONED_ANSWER),
        "{seed}"
    );
    let sent = prompts_with(&prompts, CORRECTED, 1).await;
    let successor: Vec<&String> = sent.iter().filter(|p| p.contains(CORRECTED)).collect();
    assert_eq!(successor.len(), 1, "{sent:?}");
    assert_eq!(
        successor[0].matches(CORRECTED).count(),
        1,
        "{}",
        successor[0]
    );
    assert!(
        !successor[0].contains(TYPO) && !successor[0].contains(ABANDONED_ANSWER),
        "{}",
        successor[0]
    );
    assert!(
        !any_native_resume(&starts),
        "an opening is never resumed natively"
    );
}
