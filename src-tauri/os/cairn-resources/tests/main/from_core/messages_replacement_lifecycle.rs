use cairn_core::internal::agent_process::process::RunHandle;
use cairn_core::messages::replacement_lifecycle_tests::*;
use cairn_core::runs::queries::restart_resume_tests::{host_recording, resume};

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
async fn editing_an_opening_message_keeps_the_boundary_and_seed_despite_inverted_timestamps() {
    use cairn_core::runs::queries::restart_resume_tests::{seed_node_job, seed_turn};
    use cairn_core::runs::queries::{list_job_transcript_window, TranscriptWindow};
    use cairn_db::storage::events::job_history::{load_job_history, HistoryMode};
    use cairn_db::turso::params;
    use cairn_mcp::handlers::read::batch::testing::read_batch_envelope;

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
        ["opening-boundary", seed.as_str(), original.as_str()]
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

    let (mut booted, _rebooted_backend) =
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
    // WHY: both operations can share a creation second, so their journal order is not asserted.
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

async fn edit_refused_after_the_provider_cut(
    orch: &mut cairn_core::internal::orchestrator::Orchestrator,
    db: &cairn_db::storage::LocalDb,
    job: &str,
) {
    let request = edit_request(orch, job, "refused").await;
    crash_at(orch, job, LifecyclePoint::Reserved);
    assert!(replace(orch, request).await.is_err());
    let operation = operations(db, job).await.remove(0).id;
    db.write(|conn| {
        let operation = operation.clone();
        Box::pin(async move {
            cairn_db::storage::message_replacements::mark_provider_unsafe_conn(conn, &operation)
                .await?;
            cairn_db::storage::message_replacements::fail_reserved_conn(
                conn,
                &operation,
                "native_preparation_failed",
            )
            .await
        })
    })
    .await
    .unwrap();
    assert!(provider_unsafe(db, job).await);

    let (reader, job_id) = (orch.clone(), job.to_string());
    let pending = tokio::task::spawn_blocking(move || {
        cairn_core::messages::replacement::get_pending_operator_replacement(
            &reader,
            &job_id,
            &actor(),
        )
    })
    .await
    .unwrap()
    .unwrap()
    .expect("the refused draft stays recoverable");
    assert_eq!(pending.draft, CORRECTED);
}

async fn provider_unsafe(db: &cairn_db::storage::LocalDb, job: &str) -> bool {
    count(
        db,
        "SELECT provider_continuation_unsafe FROM job_history_revisions WHERE job_id = ?1",
        job,
    )
    .await
        != 0
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_after_an_edit_refused_past_the_provider_cut_starts_from_cairns_record() {
    const LATER: &str = "and add a regression test";
    let job = "edit-refused-send";
    let (mut orch, db, prompts, starts, _backend) =
        host_recording("replacement-refused-send", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    edit_refused_after_the_provider_cut(&mut orch, &db, job).await;

    queue_operator_message(&orch, job, LATER).await;
    let sender = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::execution::jobs::continue_job_impl(
            cairn_core::execution::jobs::WakeCause::Operator,
            &sender,
            job,
            None,
            None,
            None,
        )
    })
    .await
    .unwrap()
    .unwrap();

    let delivered = prompts_with(&prompts, LATER, 1).await;
    assert_eq!(occurrences(&delivered, LATER), 1, "{delivered:#?}");
    assert!(
        !any_native_resume(&starts),
        "the provider conversation is not reused"
    );
    let prompt = delivered
        .iter()
        .find(|prompt| prompt.contains(LATER))
        .unwrap();
    assert!(
        prompt.contains(TYPO) && prompt.contains(ABANDONED_ANSWER),
        "the unedited exchange still stands in Cairn's record: {prompt}"
    );
    assert!(orch
        .process_state
        .find_process_by_session(&format!("s-{job}"))
        .is_none());
    assert!(!provider_unsafe(&db, job).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_edit_repeated_after_a_refusal_past_the_provider_cut_is_rebuilt_and_delivered_once() {
    let job = "edit-refused-retry";
    let (mut orch, db, prompts, starts, _backend) =
        host_recording("replacement-refused-retry", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    edit_refused_after_the_provider_cut(&mut orch, &db, job).await;

    let retry = edit_request(&orch, job, "retry").await;
    let outcome = replace(&orch, retry).await.unwrap().unwrap();
    assert_eq!(outcome.stage, ReplacementStage::Installed, "{outcome:?}");
    let installed = operations(&db, job)
        .await
        .into_iter()
        .find(|operation| Some(&operation.id) == outcome.operation_id.as_ref())
        .unwrap();
    let continuation: serde_json::Value =
        serde_json::from_str(installed.continuation.as_deref().unwrap()).unwrap();
    assert!(
        continuation
            .to_string()
            .contains("provider_history_uncertain"),
        "{continuation}"
    );

    let delivered = prompts_with(&prompts, CORRECTED, 1).await;
    assert_eq!(occurrences(&delivered, CORRECTED), 1, "{delivered:#?}");
    assert_eq!(occurrences(&delivered, ABANDONED_ANSWER), 0);
    assert!(!any_native_resume(&starts));
    assert!(!provider_unsafe(&db, job).await);
}

const SUPERSEDING: &str = "revert the parser change instead";

async fn operation_of(
    db: &cairn_core_base::storage::LocalDb,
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

async fn later_send_in_the_recovery_window(
    name: &str,
    job: &str,
    swallowed_starts: usize,
) -> (
    cairn_core::internal::orchestrator::Orchestrator,
    std::sync::Arc<cairn_core_base::storage::LocalDb>,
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

    correction_control_ready(&booted).await;
    resume(&booted).await;
    assert_adopted_once(&db, &prompts, job, &installed).await;
}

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

async fn archive_job(db: &cairn_db::storage::LocalDb, job: &str) {
    let archived = cairn_core_base::archival::archive_execution(
        db,
        cairn_core_base::archival::ArchiveTarget {
            execution_id: format!("exec-{job}"),
            ranges: vec![],
        },
    )
    .await
    .unwrap();
    assert!(archived.zstd > 0);
}

async fn correction_proof(
    db: &cairn_db::storage::LocalDb,
    job: &'static str,
    head: &str,
) -> (&'static str, bool) {
    let unproven = db
        .read(move |conn| {
            Box::pin(async move {
                cairn_db::storage::message_replacements::unproven_replacement_context_conn(
                    conn, job,
                )
                .await
            })
        })
        .await
        .unwrap()
        .is_some();
    (
        recovery_control_restart_binding(db, job, head)
            .await
            .unwrap(),
        unproven,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archived_history_never_proves_or_disproves_an_answer_it_cannot_show() {
    use cairn_db::storage::history_pack::testing::{archive_for_test, publish_for_test};
    const OWED: (&str, bool) = ("current", true);
    const UNKNOWN: (&str, bool) = ("none", true);
    const ANSWERED: (&str, bool) = ("none", false);

    let job = "edit-archived";
    let (orch, db, _prompts, _starts, _backend) =
        host_recording("replacement-archived", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let (host, _running_backend, installed) = crash_after_install_running(orch, &db, job).await;
    let run = installed.new_run_id.clone().unwrap();
    let head = installed.new_turn_id.clone().unwrap();
    host_only_rows(&db, &run).await;
    let (_booted, _booted_backend, _delivered) = recovery_control_reboot_swept(host).await;

    assert_eq!(correction_proof(&db, job, &head).await, OWED);
    archive_job(&db, job).await;
    assert_eq!(
        correction_proof(&db, job, &head).await,
        OWED,
        "an archived API error is no answer"
    );

    let api_error = format!("host-{run}-4");
    for (codec, expected) in [("none", UNKNOWN), ("zstd_v1", OWED)] {
        db.execute(
            "UPDATE events SET codec = ?1 WHERE id = ?2",
            (codec, api_error.clone()),
        )
        .await
        .unwrap();
        assert_eq!(correction_proof(&db, job, &head).await, expected, "{codec}");
    }

    model_answer(&db, &run).await;
    assert_eq!(correction_proof(&db, job, &head).await, ANSWERED);
    archive_job(&db, job).await;
    assert_eq!(
        correction_proof(&db, job, &head).await,
        ANSWERED,
        "archived"
    );

    db.execute(
        "UPDATE runs SET status = 'exited' WHERE job_id = ?1",
        (job,),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE issues SET status = 'merged', completed_at = 1 WHERE id = 'i-' || ?1",
        (job,),
    )
    .await
    .unwrap();
    publish_for_test(&db, &format!("exec-{job}")).await;
    let tallies = archive_for_test(&db).await;
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM events WHERE run_id = ?1", &run).await,
        0,
        "{tallies:?}"
    );
    assert_eq!(correction_proof(&db, job, &head).await, UNKNOWN, "evicted");
}
