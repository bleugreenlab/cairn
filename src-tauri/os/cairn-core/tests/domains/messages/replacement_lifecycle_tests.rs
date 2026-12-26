use cairn_core::messages::queued::Delivery;
use cairn_core::messages::replacement::{
    get_editable_operator_delivery, get_pending_operator_replacement, launch_fenced, ReplaceOutcome,
};
use cairn_core::messages::replacement_lifecycle_tests::*;
use cairn_core::runs::queries::restart_resume_tests::{host_recording, reboot, resume};
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::message_replacements::{self as journal};
use cairn_db::turso::params;
use std::sync::{Arc, Mutex};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_between_reserve_and_stop_fails_the_edit_and_is_delivered_once() {
    const LATER: &str = "and add a regression test";
    let job = "edit-send";
    let (mut orch, db, prompts, _starts, _backend) =
        host_recording("replacement-send", false).await;
    crate::common::unit_test_defaults(&orch);
    job_with_answered_message(&orch, &db, job, 1).await;
    let request = edit_request(&orch, job, "k").await;

    let fenced_launch = Arc::new(Mutex::new(None));
    let observed = fenced_launch.clone();
    let sender = orch.clone();
    hook(&mut orch, job, LifecyclePoint::Reserved, move || {
        cairn_core::messages::queued::enqueue_idempotent_attributed(
            &sender.db.local,
            "edit-send",
            LATER,
            Delivery::Queue,
            "later",
            &actor(),
            None,
        )
        .unwrap();
        *observed.lock().unwrap() = Some(cairn_core::execution::jobs::continue_job_impl(
            cairn_core::execution::jobs::WakeCause::Addressed,
            &sender,
            "edit-send",
            None,
            None,
            None,
        ));
    });

    let outcome = replace(&orch, request).await.unwrap().unwrap();
    assert_eq!(outcome.stage, ReplacementStage::Failed, "{outcome:?}");
    assert_eq!(outcome.failure_code.as_deref(), Some("send_conflict"));
    assert_eq!(
        outcome.draft.as_deref(),
        Some(CORRECTED),
        "the draft is returned"
    );
    assert!(
        fenced_launch
            .lock()
            .unwrap()
            .as_ref()
            .expect("the send was nudged")
            .is_err(),
        "the send does not launch while the reservation is fenced"
    );
    assert!(!launch_fenced(job));

    let delivered = prompts_with(&prompts, LATER, 1).await;
    assert_eq!(occurrences(&delivered, LATER), 1, "{delivered:#?}");
    assert_eq!(
        occurrences(&delivered, CORRECTED),
        0,
        "the failed draft is never sent"
    );
    assert_eq!(
        one_text(
            &db,
            "SELECT current_session_id FROM jobs WHERE id = ?1",
            job
        )
        .await
        .as_deref(),
        Some("s-edit-send"),
        "no history switch"
    );
    assert_eq!(user_events_with(&db, job, CORRECTED).await, 0);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM sessions WHERE job_id = ?1", job).await,
        1
    );

    let (reader, job_id) = (orch.clone(), job.to_string());
    let pending = tokio::task::spawn_blocking(move || {
        get_pending_operator_replacement(&reader, &job_id, &actor())
    })
    .await
    .unwrap()
    .unwrap()
    .expect("the failed draft stays recoverable");
    assert_eq!(
        (pending.stage, pending.draft.as_str()),
        (ReplacementStage::Failed, CORRECTED)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_after_reserve_before_install_fails_on_boot_and_keeps_the_draft() {
    let job = "edit-crash-reserved";
    let (mut orch, db, prompts, _starts, _backend) =
        host_recording("replacement-crash-reserved", false).await;
    crate::common::unit_test_defaults(&orch);
    job_with_answered_message(&orch, &db, job, 1).await;
    let request = edit_request(&orch, job, "k").await;
    crash_at(&mut orch, job, LifecyclePoint::Reserved);

    assert!(replace(&orch, request).await.is_err());
    assert!(
        !launch_fenced(job),
        "the fence is process-local and dies with the host"
    );
    let reserved = operations(&db, job).await.remove(0);
    assert_eq!(reserved.stage, ReplacementStage::Reserved);

    let (booted, _rebooted_backend) = reboot(&orch, prompts.clone());
    crate::common::unit_test_defaults(&booted);
    drop(orch);
    boot_sweep(&booted, reserved.created_at + 1).await;
    resume(&booted).await;

    let failed = operations(&db, job).await.remove(0);
    assert_eq!(
        (failed.stage, failed.failure_code.as_deref()),
        (ReplacementStage::Failed, Some("restart_before_install"))
    );
    assert_eq!(
        one_text(
            &db,
            "SELECT current_session_id FROM jobs WHERE id = ?1",
            job
        )
        .await
        .as_deref(),
        Some("s-edit-crash-reserved"),
        "the old history stays active"
    );
    assert_eq!(user_events_with(&db, job, CORRECTED).await, 0);
    let delivered = prompts_with(&prompts, CORRECTED, 0).await;
    assert_eq!(
        occurrences(&delivered, CORRECTED),
        0,
        "a reservation is never resent automatically"
    );

    let (reader, job_id) = (booted.clone(), job.to_string());
    let (pending, editable) = tokio::task::spawn_blocking(move || {
        (
            get_pending_operator_replacement(&reader, &job_id, &actor()),
            get_editable_operator_delivery(&reader, &job_id, &actor()),
        )
    })
    .await
    .unwrap();
    let pending = pending.unwrap().expect("the draft survives the restart");
    assert_eq!(pending.draft, CORRECTED);
    assert_eq!(
        editable.unwrap().map(|editable| editable.delivery_id),
        Some(failed.target_delivery_id),
        "a fresh edit can start over"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stateless_backend_offers_no_edit_and_refuses_a_direct_replacement() {
    let job = "edit-stateless";
    let (orch, db, prompts, _starts, _backend) =
        host_recording("replacement-stateless", false).await;
    crate::common::unit_test_defaults(&orch);
    job_with_answered_message(&orch, &db, job, 1).await;
    let request = edit_request(&orch, job, "k").await;
    db.execute(
        "UPDATE sessions SET backend = 'openrouter' WHERE id = ?1",
        params!["s-edit-stateless"],
    )
    .await
    .unwrap();
    const EVENTS: &str =
        "SELECT COUNT(*) FROM events e JOIN runs r ON r.id = e.run_id WHERE r.job_id = ?1";
    let before = (
        count(&db, EVENTS, job).await,
        count(
            &db,
            "SELECT COUNT(*) FROM operator_deliveries WHERE job_id = ?1",
            job,
        )
        .await,
    );

    let (reader, job_id) = (orch.clone(), job.to_string());
    let editable = tokio::task::spawn_blocking(move || {
        get_editable_operator_delivery(&reader, &job_id, &actor())
    })
    .await
    .unwrap()
    .unwrap();
    assert!(editable.is_none(), "no Edit on a stateless backend");

    let outcome = replace(&orch, request).await.unwrap().unwrap();
    assert_eq!(
        outcome,
        ReplaceOutcome {
            operation_id: None,
            stage: ReplacementStage::Failed,
            failure_code: Some(ReplacementConflict::UnsupportedBackend.code().to_string()),
            draft: Some(CORRECTED.to_string()),
        }
    );
    assert!(operations(&db, job).await.is_empty(), "nothing reserved");
    assert!(!launch_fenced(job));
    assert_eq!(
        (
            count(&db, EVENTS, job).await,
            count(
                &db,
                "SELECT COUNT(*) FROM operator_deliveries WHERE job_id = ?1",
                job,
            )
            .await,
        ),
        before,
        "raw rows are untouched"
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM sessions WHERE job_id = ?1", job).await,
        1
    );
    assert_eq!(occurrences(&prompts.lock().unwrap(), CORRECTED), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unverified_or_framed_thread_opening_is_never_editable() {
    let (orch, db, prompts, _starts, _backend) =
        host_recording("replacement-opening-unedited", false).await;
    crate::common::unit_test_defaults(&orch);
    let quiet = opening_delivered(&orch, &db, "opening-quiet", false, "").await;
    let latest = cairn_db::operator_deliveries::latest(&db, "opening-quiet")
        .await
        .unwrap()
        .expect("the launch records the unverified opening");
    assert_eq!(latest.id, quiet);
    assert!(cairn_db::operator_deliveries::author_principal(&latest.author_provenance).is_none());
    assert!(!opening_editable(&orch, "opening-quiet").await);

    const PIERCED: &str = "[Interrupt wake pierced mute] ";
    opening_delivered(&orch, &db, "opening-framed", true, PIERCED).await;
    assert!(cairn_db::operator_deliveries::latest(&db, "opening-framed")
        .await
        .unwrap()
        .is_none());
    assert!(!opening_editable(&orch, "opening-framed").await);
    let later = db
        .read(|conn| {
            Box::pin(
                async move { journal::later_operator_input_conn(conn, "opening-framed").await },
            )
        })
        .await
        .unwrap();
    assert!(!later, "a framed opening is not input still waiting");
    assert_eq!(
        user_events_with(&db, "opening-framed", PIERCED.trim()).await,
        1,
        "the framing stays on the one carrying event"
    );
    let sent = prompts_with(&prompts, TYPO, 2).await;
    assert_eq!(
        occurrences(&sent, TYPO),
        2,
        "each opening reached the provider once"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_thread_opening_held_in_admission_across_a_restart_is_recorded_once() {
    let job = "opening-held";
    let (orch, db, prompts, _starts, _backend) =
        host_recording("replacement-opening-held", true).await;
    crate::common::unit_test_defaults(&orch);
    let message = opening_delivered(&orch, &db, job, true, "").await;
    let rows = |db: Arc<LocalDb>| async move {
        count(
            &db,
            "SELECT COUNT(*) FROM operator_deliveries WHERE job_id = ?1",
            job,
        )
        .await
    };
    let held = (
        correction_control_queued_launches(&db, job).await,
        user_events_with(&db, job, TYPO).await,
        rows(db.clone()).await,
    );
    assert!(
        prompts.lock().unwrap().is_empty(),
        "nothing before readiness"
    );

    let (booted, _rebooted_backend) =
        cairn_core::runs::queries::restart_resume_tests::reboot_in_recovery(&orch, prompts.clone());
    drop(orch);
    boot_sweep(&booted, chrono::Utc::now().timestamp() + 1).await;
    resume(&booted).await;
    correction_control_ready(&booted).await;
    resume(&booted).await;

    let sent = prompts_with(&prompts, TYPO, 1).await;
    let after = (
        correction_control_queued_launches(&db, job).await,
        user_events_with(&db, job, TYPO).await,
        rows(db.clone()).await,
    );
    assert_eq!(
        (held, occurrences(&sent, TYPO), after),
        ((1, 1, 1), 1, (0, 1, 1)),
        "(queued launches, carrying events, ledger rows) while held; prompts; after readiness"
    );
    let delivery = cairn_db::operator_deliveries::latest(&db, job)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(delivery.id, message);
    opening_answered(&booted, &db, &delivery).await;
    assert!(opening_editable(&booted, job).await);
}
