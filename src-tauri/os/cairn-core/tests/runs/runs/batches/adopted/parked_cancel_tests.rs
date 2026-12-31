use cairn_common::executor_protocol::CellOutcome;
use cairn_core::runs::batches::adopted::parked_cancel_testing::*;
use cairn_core::runs::batches::adopted::testing::*;
use cairn_core::runs::batches::adopted::*;
use cairn_core::runs::batches::cancel::{cancel_batch, CancelReport};
use cairn_core::runs::batches::{detached, PersistedSettlement};
use cairn_core::runs::batches::{BatchControl, DurableCancel};
use cairn_core::runs::durable_suspend::{self, Condition};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use std::time::Duration;
#[tokio::test]
async fn an_unenrolled_holder_seals_only_its_local_capture() {
    seals_only_its_local_capture("cairn://p/prj/1/1/builder/calls/7/items/0/output").await;
}

#[tokio::test]
async fn an_unenrolled_holder_seals_a_thread_calls_capture() {
    seals_only_its_local_capture("cairn://p/prj/t/judgment/calls/7/items/0/output").await;
}

async fn seals_only_its_local_capture(output: &str) {
    use cairn_core_base::execution_outputs::{
        accept_batch_attempt, append_batch, read_owner, BatchCapture, OutputState,
    };

    cairn_common::scratch::testing::pin_private_root();
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = fixture(root.path()).await;
    crate::unit_defaults(&orch);
    let Ok(cairn_uri::CairnResource::ExecutionOutput { owner }) =
        cairn_uri::delegate_thread_descendant(cairn_uri::parse_uri(output).unwrap())
    else {
        panic!("{output} is an execution output");
    };
    assert_eq!(owner.uri(), output);
    let registration = BatchCapture::prepare(
        &cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
        &owner,
        "request-unenrolled",
        "p",
        "job-1",
    );
    db.write(move |conn| {
        let registration = registration.clone();
        Box::pin(async move {
            cairn_core::execution::resolution_cleanups::register_output_capture(conn, &registration)
                .await
        })
    })
    .await
    .unwrap();
    db.execute(
        "INSERT INTO execution_queue
             (event_id,entry_id,sequence,runner_incarnation,request_id,attempt_id,project_id,
              state,executor_id,constraints_json,scoring_json,horizon_unix_ms,created_at)
             VALUES ('event','entry',1,'runner','request-unenrolled','attempt','p',
                     'claimed','old-holder','{}','{}',0,1)",
        (),
    )
    .await
    .unwrap();
    assert!(
        accept_batch_attempt(orch.output_access(), &owner, "attempt")
            .await
            .unwrap()
    );
    assert!(
        append_batch(orch.output_access(), &owner, "attempt", b"retained tail\n")
            .await
            .unwrap()
            .is_some()
    );

    settle_gone_captures(
        &orch,
        &db,
        "request-unenrolled",
        Some("other-holder"),
        false,
    )
    .await;
    let live = read_owner(orch.output_access(), &owner, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(live.state, OutputState::Live);

    settle_gone_captures(&orch, &db, "request-unenrolled", Some("old-holder"), false).await;
    let settled = read_owner(orch.output_access(), &owner, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(settled.state, OutputState::Settled);
    assert_eq!(settled.capture, "incomplete");
    assert_eq!(settled.exit_code, None);
    assert_eq!(settled.bytes, b"retained tail\n");
    assert!(settled.capture_note.unwrap().contains("no longer enrolled"));
    assert!(
        append_batch(orch.output_access(), &owner, "attempt", b"late")
            .await
            .unwrap()
            .is_none()
    );
}

async fn park(db: &LocalDb, wait_id: &str, request_id: &str, settlement: PersistedSettlement) {
    park_condition(db, wait_id, run_batch(request_id, settlement)).await;
}
fn run_batch(request_id: &str, settlement: PersistedSettlement) -> Condition {
    Condition::RunBatch {
        request_id: request_id.into(),
        commits: settlement.commits(),
        label: None,
        host: false,
        identity: None,
        verdict_only: false,
        settlement: Some(Box::new(settlement)),
        bound: None,
    }
}
async fn adopted(db: &LocalDb, request_id: &str, outcome: &CellOutcome) -> AdoptedRow {
    let outcome_json = serde_json::to_string(outcome).unwrap();
    db.execute(
            "INSERT INTO run_batch_adopted_outcomes(request_id,attempt_id,job_id,executor_id,machine,outcome_json,state,received_ms,claimed_by_incarnation)
             VALUES(?1,'attempt-1','job-1','executor','machine',?2,'publishing',1,'incarnation')",
            params![request_id, outcome_json.as_str()],
        )
        .await
        .unwrap();
    AdoptedRow {
        request_id: request_id.into(),
        attempt_id: "attempt-1".into(),
        executor_id: "executor".into(),
        machine: "machine".into(),
        outcome_json,
        state: "publishing".into(),
        report: None,
        verdict: None,
    }
}
fn cancelled_outcome(request_id: &str) -> CellOutcome {
    CellOutcome::Cancelled {
        request_id: request_id.into(),
        attempt_id: "attempt-1".into(),
    }
}
#[tokio::test]
async fn adopted_settlement_records_the_observed_checkout_before_publication() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = fixture(root.path()).await;
    crate::unit_defaults(&orch);
    let id = "adopted-execution-facts";
    let commit = "b313e89820c1bcd0b3cfa35cca3e4522feefda43";
    let result_ms = 1_798_262_900_123_i64;
    park_condition(
        &db,
        "wait-adopted-evidence",
        Condition::RunBatch {
            request_id: id.into(),
            commits: true,
            label: None,
            host: false,
            identity: None,
            verdict_only: false,
            settlement: None,
            bound: None,
        },
    )
    .await;
    db.execute(
            "INSERT INTO run_batch_requests(request_id,job_id,run_id,project_id,received_ms,item_count) VALUES(?1,'job-1','run-1','p',1,1)",
            params![id],
        )
        .await
        .unwrap();
    let outcome = CellOutcome::Completed {
        request_id: id.into(),
        attempt_id: "attempt-1".into(),
        exit_code: Some(0),
        output: serde_json::json!([{
            "header": "shell", "body": "", "succeeded": true, "suspended": false,
            "exitCode": 0, "startedAtUnixMs": 100, "finishedAtUnixMs": 101, "durationMs": 1
        }])
        .to_string(),
        timed_out: false,
        metadata: serde_json::from_value(serde_json::json!({
            "slotId": "cell", "cellEpoch": 1, "startedAtUnixMs": 100,
            "finishedAtUnixMs": result_ms, "checkoutCommit": commit
        }))
        .unwrap(),
        mutation_delta: None,
        sandbox_denials: Vec::new(),
        tracked_modifications: None,
        node_scratch: None,
    };
    let row = adopted(&db, id, &outcome).await;
    assert!(settle(&orch, &db, &row).await.is_ok());
    let facts = db
            .query_one(
                "SELECT result_outcome, ran_commit, result_ms FROM run_batch_requests WHERE request_id=?1",
                params![id],
                |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
            )
            .await
            .unwrap();
    assert_eq!(facts, ("succeeded".into(), commit.into(), result_ms));
}

const RECOVERY_REF: &str = "refs/cairn/stranded/job/attempt-1";

fn completed_with(
    id: &str,
    body: &str,
    checkout: serde_json::Value,
    delta: Option<&str>,
) -> CellOutcome {
    CellOutcome::Completed {
        request_id: id.into(),
        attempt_id: "attempt-1".into(),
        exit_code: Some(0),
        output: serde_json::json!([{
            "header": "shell", "body": body, "succeeded": true, "suspended": false,
            "exitCode": 0, "startedAtUnixMs": 100, "finishedAtUnixMs": 101, "durationMs": 1
        }])
        .to_string(),
        timed_out: false,
        metadata: serde_json::from_value(serde_json::json!({
            "slotId": "cell", "cellEpoch": 1, "startedAtUnixMs": 100,
            "finishedAtUnixMs": 101, "checkoutSettlement": checkout
        }))
        .unwrap(),
        mutation_delta: delta.map(|commit| {
            Box::new(cairn_common::executor_protocol::MutationDelta {
                base_commit: "b".repeat(40),
                delta_commit: commit.into(),
                upload_receipt: None,
            })
        }),
        sandbox_denials: Vec::new(),
        tracked_modifications: None,
        node_scratch: None,
    }
}

fn unsaved_commit() -> serde_json::Value {
    serde_json::json!({
        "publicationFailure": format!(
            "failed to upload sealed mutation delta after execution: disk full. Commit abc keeps a copy on this machine only, at `{RECOVERY_REF}`."
        )
    })
}

fn without_settlement_record(id: &str, commits: bool) -> Condition {
    Condition::RunBatch {
        request_id: id.into(),
        commits,
        label: None,
        host: false,
        identity: None,
        verdict_only: false,
        settlement: None,
        bound: None,
    }
}

async fn settled_result(
    claim: Option<Condition>,
    id: &str,
    outcome: CellOutcome,
) -> (String, String) {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = fixture(root.path()).await;
    crate::unit_defaults(&orch);
    if let Some(claim) = claim {
        park_condition(&db, "wait-checkout", claim).await;
    }
    let row = adopted(&db, id, &outcome).await;
    match settle(&orch, &db, &row).await {
        Ok(settled) => settled,
        Err(Interrupted::Retry(why)) => panic!("the result did not settle: {why}"),
    }
}

#[tokio::test]
async fn an_unclaimed_adopted_result_reports_its_checkout_settlement() {
    let id = "checkout-unclaimed";
    let (text, verdict) = settled_result(
        None,
        id,
        completed_with(id, "command output", unsaved_commit(), None),
    )
    .await;
    assert_eq!(verdict, "checkout settlement failed");
    assert!(text.contains("command output"), "{text}");
    assert!(
        text.contains("Checkout publication failed: failed to upload"),
        "{text}"
    );
    assert!(text.contains(RECOVERY_REF), "{text}");

    let (text, verdict) = settled_result(
        None,
        id,
        completed_with(
            id,
            "command output",
            serde_json::json!({"excludedNestedRepositories": ["vendor/nested"]}),
            None,
        ),
    )
    .await;
    assert_eq!(verdict, detached::SUCCEEDED_VERDICT);
    assert!(text.contains("Excluded nested repositories"), "{text}");
    assert!(text.contains("vendor/nested"), "{text}");
}

#[tokio::test]
async fn an_adopted_result_without_a_settlement_record_reports_its_checkout_settlement() {
    let id = "checkout-unrecorded";
    let (text, verdict) = settled_result(
        Some(without_settlement_record(id, false)),
        id,
        completed_with(
            id,
            "command output",
            serde_json::json!({"cleanupFailure": "index.lock exists"}),
            None,
        ),
    )
    .await;
    assert_eq!(verdict, "checkout settlement failed");
    assert!(
        text.contains("Checkout cleanup failed: index.lock exists"),
        "{text}"
    );

    let (text, verdict) = settled_result(
        Some(without_settlement_record(id, true)),
        id,
        completed_with(id, "command output", unsaved_commit(), None),
    )
    .await;
    assert_eq!(verdict, "checkout settlement failed");
    assert!(text.contains("disk full"), "{text}");
    assert!(text.contains(RECOVERY_REF), "{text}");
    assert!(
        !text.contains("predates what Cairn needs"),
        "the executor's failure is the cause: {text}"
    );
}

#[tokio::test]
async fn an_unrecoverable_delta_still_reports_its_checkout_settlement() {
    let id = "checkout-unrecovered";
    let claim = || {
        run_batch(
            id,
            PersistedSettlement::for_test(Some("feat: it"), None, None),
        )
    };
    let sealed = "c".repeat(40);
    let (text, verdict) = settled_result(
        Some(claim()),
        id,
        completed_with(
            id,
            "command output",
            serde_json::json!({
                "cleanupFailure": "index.lock exists",
                "excludedNestedRepositories": ["vendor/nested"]
            }),
            Some(&sealed),
        ),
    )
    .await;
    assert_eq!(verdict, "checkout settlement failed");
    assert!(text.contains("does not name the request"), "{text}");
    assert!(
        text.contains("Checkout cleanup failed: index.lock exists"),
        "{text}"
    );
    assert!(text.contains("vendor/nested"), "{text}");

    let (text, verdict) = settled_result(
        Some(claim()),
        id,
        completed_with(
            id,
            "command output",
            serde_json::json!({"excludedNestedRepositories": ["vendor/nested"]}),
            Some(&sealed),
        ),
    )
    .await;
    assert_eq!(
        verdict, "its outcome is unknown",
        "no branch is recorded to look on: {text}"
    );
    assert!(text.contains("vendor/nested"), "{text}");
}

#[tokio::test]
async fn a_replayed_adopted_result_keeps_its_checkout_settlement_verdict() {
    let id = "checkout-replayed";
    for commits in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = fixture(root.path()).await;
        crate::unit_defaults(&orch);
        detached::insert(
            &db,
            &detached::DetachedBatch {
                job_id: "job-1".into(),
                run_id: "run-1".into(),
                commits,
                ..detached::testing::running(id)
            },
        )
        .await
        .unwrap();
        let outcome = completed_with(id, "command output", unsaved_commit(), None);
        let row = adopted(&db, id, &outcome).await;
        let Ok((text, verdict)) = settle(&orch, &db, &row).await else {
            panic!("the result did not settle");
        };
        assert_eq!(verdict, "checkout settlement failed");
        record_settlement(&db, &row, "incarnation", &verdict, &text)
            .await
            .unwrap()
            .expect("the report is recorded before delivery");

        drive(&orch, id).await;

        let delivered = detached::load(&db, id).await.unwrap().unwrap();
        assert_eq!(delivered.state, detached::DetachedState::Settled);
        assert_eq!(
            delivered.verdict.as_deref(),
            Some("checkout settlement failed")
        );
        assert!(
            delivered.output.as_deref().unwrap().contains(RECOVERY_REF),
            "{delivered:?}"
        );
    }
}

fn completed_with_output(id: &str, output: String, delta: Option<&str>) -> CellOutcome {
    let mut outcome = completed_with(id, "", serde_json::json!({}), delta);
    let CellOutcome::Completed { output: slot, .. } = &mut outcome else {
        unreachable!()
    };
    *slot = output;
    outcome
}

fn items_exiting(codes: &[i32]) -> String {
    serde_json::Value::from_iter(codes.iter().map(|code| {
        serde_json::json!({
            "header": "shell", "body": "", "succeeded": *code == 0, "suspended": false,
            "exitCode": code, "startedAtUnixMs": 100, "finishedAtUnixMs": 101, "durationMs": 1
        })
    }))
    .to_string()
}

async fn row_state(db: &LocalDb, id: &str) -> Option<String> {
    db.query_opt_text(
        "SELECT state FROM run_batch_adopted_outcomes WHERE request_id=?1",
        params![id],
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn a_result_recorded_before_a_restart_is_delivered_with_its_own_verdict() {
    let id = "replayed-verdict";
    for (codes, expected) in [
        (&[0][..], "succeeded"),
        (&[0, 1][..], "1 of 2 items failed"),
    ] {
        for parked in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let (orch, db) = fixture(root.path()).await;
            crate::unit_defaults(&orch);
            if parked {
                park_condition(&db, "wait-replayed", without_settlement_record(id, false)).await;
                db.execute(
                        "INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,predecessor_id,created_at,updated_at) VALUES ('next','session-1','run-1','job-1',2,'yielded','initial','pred-turn',2,2)",
                        (),
                    )
                    .await
                    .unwrap();
            } else {
                detached::insert(
                    &db,
                    &detached::DetachedBatch {
                        job_id: "job-1".into(),
                        run_id: "run-1".into(),
                        ..detached::testing::running(id)
                    },
                )
                .await
                .unwrap();
            }
            let row = adopted(
                &db,
                id,
                &completed_with_output(id, items_exiting(codes), None),
            )
            .await;
            let Ok((text, verdict)) = settle(&orch, &db, &row).await else {
                panic!("the result did not settle");
            };
            assert_eq!(verdict, expected);
            record_settlement(&db, &row, "incarnation", &verdict, &text)
                .await
                .unwrap()
                .expect("the report is recorded before delivery");

            drive(&orch, id).await;

            assert_eq!(row_state(&db, id).await.as_deref(), Some("delivered"));
            if parked {
                let is_error = db
                    .query_opt_i64(
                        "SELECT resolution_is_error FROM agent_waits WHERE id='wait-replayed'",
                        (),
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    is_error,
                    Some((expected != "succeeded") as i64),
                    "{expected}"
                );
            }
            let delivered = detached::load(&db, id).await.unwrap().unwrap();
            assert_eq!(delivered.verdict.as_deref(), Some(expected));
        }
    }
}

#[tokio::test]
async fn a_row_published_without_a_verdict_is_still_delivered() {
    let id = "published-without-verdict";
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = fixture(root.path()).await;
    crate::unit_defaults(&orch);
    detached::insert(
        &db,
        &detached::DetachedBatch {
            job_id: "job-1".into(),
            run_id: "run-1".into(),
            ..detached::testing::running(id)
        },
    )
    .await
    .unwrap();
    adopted(
        &db,
        id,
        &completed_with_output(id, items_exiting(&[0]), None),
    )
    .await;
    db.execute(
            "UPDATE run_batch_adopted_outcomes SET state='published',report='the report' WHERE request_id=?1",
            params![id],
        )
        .await
        .unwrap();

    drive(&orch, id).await;

    assert_eq!(row_state(&db, id).await.as_deref(), Some("delivered"));
    let delivered = detached::load(&db, id).await.unwrap().unwrap();
    assert_eq!(delivered.state, detached::DetachedState::Settled);
    assert_eq!(delivered.output.as_deref(), Some("the report"));
}

#[tokio::test]
async fn an_unreadable_result_never_succeeds_or_denies_a_commit_it_cannot_rule_out() {
    let id = "unreadable";
    let sealed = "c".repeat(40);
    let with_record = |message| run_batch(id, PersistedSettlement::for_test(message, None, None));
    for (label, claim, delta) in [
        ("unclaimed", None, None),
        (
            "no commit",
            Some(without_settlement_record(id, false)),
            None,
        ),
        ("no commit, recorded", Some(with_record(None)), None),
        (
            "nothing to commit",
            Some(with_record(Some("feat: it"))),
            None,
        ),
        ("unclaimed commit", None, Some(sealed.as_str())),
        (
            "unrecorded commit",
            Some(without_settlement_record(id, true)),
            Some(sealed.as_str()),
        ),
        (
            "commit with no known branch",
            Some(with_record(Some("feat: it"))),
            Some(sealed.as_str()),
        ),
    ] {
        let (text, verdict) = settled_result(
            claim,
            id,
            completed_with_output(id, "not json".into(), delta),
        )
        .await;
        assert_eq!(verdict, "its outcome is unknown", "{label}: {text}");
        assert!(
            text.contains("result could not be read back"),
            "{label}: {text}"
        );
        assert!(!text.contains("could not be published"), "{label}: {text}");
        assert!(!text.contains("is on the branch"), "{label}: {text}");
        assert_eq!(
            text.contains("committed nothing"),
            delta.is_none(),
            "{label}: {text}"
        );
        assert_eq!(
            text.contains("may have landed") && text.contains("cairn:@/vcs/log"),
            delta.is_some(),
            "{label}: {text}"
        );
    }
}

#[tokio::test]
async fn long_output_gives_way_to_the_checkout_settlement() {
    let id = "checkout-long";
    let limit = cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES;
    let nested: Vec<String> = (0..2_000).map(|n| format!("vendor/nested-{n}")).collect();
    let mut crowded = unsaved_commit();
    crowded["excludedNestedRepositories"] = serde_json::json!(nested);
    for body in ["x".repeat(limit), "line of output\n".repeat(limit)] {
        for checkout in [unsaved_commit(), crowded.clone()] {
            for claim in [None, Some(without_settlement_record(id, true))] {
                let (text, verdict) =
                    settled_result(claim, id, completed_with(id, &body, checkout.clone(), None))
                        .await;
                assert_eq!(verdict, "checkout settlement failed");
                assert!(text.len() <= limit, "{} bytes", text.len());
                assert!(text.contains("disk full"), "{text}");
                assert!(text.contains(RECOVERY_REF), "{text}");
            }
        }
    }
}

#[tokio::test]
async fn an_adopted_failed_batch_records_the_commit_it_landed() {
    let root = tempfile::tempdir().unwrap();
    let (_orch, db) = fixture(root.path()).await;
    let id = "adopted-failed-commit";
    let row = adopted(&db, id, &cancelled_outcome(id)).await;
    let report = "1 of 1 item failed: item 1 exited 1.\n\ngrep: \u{2713} Committed changes (abc1234)\n\n\u{26a0}\u{fe0f} Committed changes (0123abcd4567) +1/-1 — despite item failure";
    let sealed = record_settlement(&db, &row, "incarnation", "failed", report)
        .await
        .unwrap()
        .unwrap();
    assert!(sealed.starts_with("1 of 1 item failed"), "{sealed}");
    let commit = db
        .query_opt_text(
            "SELECT published_commit FROM run_batch_adopted_outcomes WHERE request_id=?1",
            params![id],
        )
        .await
        .unwrap();
    assert_eq!(commit.as_deref(), Some("0123abcd4567"));
}
#[tokio::test]
async fn a_live_parked_publication_cancel_survives_a_restart_into_the_adopted_report() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = fixture(root.path()).await;
    crate::unit_defaults(&orch);
    let id = "adopted-live-parked-note";
    park(
        &db,
        "wait-live",
        id,
        PersistedSettlement::for_test(None, None, None),
    )
    .await;
    let control = BatchControl::with_request_id(id, true);
    let live = detached::LiveBatch::claim(&control);
    orch.fleet
        .observe_result_upload(id, "attempt-1", Some(1_000_000));
    let report = cancel_batch(&orch, &db, id, "operator", Duration::ZERO).await;
    assert_eq!(report, CancelReport::AlreadySettling);
    let note = control
        .late_cancel_note()
        .expect("the live task holds the note");
    let durable = db
            .query_opt_text(
                "SELECT json_extract(condition_json,'$.settlement.late_cancel') FROM agent_waits WHERE id='wait-live'",
                (),
            )
            .await
            .unwrap();
    assert_eq!(durable.as_deref(), Some(note.as_str()));
    assert!(detached::load(&db, id).await.unwrap().is_none());

    db.execute(
        "UPDATE agent_waits SET state='resolved' WHERE id='wait-live'",
        (),
    )
    .await
    .unwrap();
    let stale = run_batch(id, PersistedSettlement::for_test(None, None, None));
    park_condition(&db, "wait-stale-snapshot", stale.clone()).await;
    control.persist_cancel_notes_for_test(&db).await.unwrap();
    let copied = db.query_opt_text(
            "SELECT json_extract(condition_json,'$.settlement.late_cancel') FROM agent_waits WHERE id='wait-stale-snapshot'",
            (),
        ).await.unwrap();
    assert_eq!(copied.as_deref(), Some(note.as_str()));
    db.write(|c| {
        let stale = stale.clone();
        Box::pin(async move {
            detached::insert_converted(
                c,
                "wait-stale-snapshot",
                "job-1",
                "run-1",
                &stale,
                "converted from a stale snapshot",
                2,
            )
            .await
        })
    })
    .await
    .unwrap();
    let converted = detached::load(&db, id).await.unwrap().unwrap();
    assert_eq!(
        converted.settlement.unwrap().late_cancel.as_deref(),
        Some(note.as_str())
    );

    drop(live);
    assert!(detached::live_control(id).is_none());
    let row = adopted(&db, id, &cancelled_outcome(id)).await;
    let sealed = record_settlement(&db, &row, "incarnation", "succeeded", "completed")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sealed, format!("completed\n\nNote: {note}."));
}
#[tokio::test]
async fn a_detached_publication_cancel_is_sealed_with_its_adopted_report() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = fixture(root.path()).await;
    crate::unit_defaults(&orch);
    let id = "adopted-detached-note";
    detached::insert(
        &db,
        &detached::DetachedBatch {
            request_id: id.into(),
            job_id: "job-1".into(),
            run_id: "run-1".into(),
            label: Some("the batch".into()),
            identity: None,
            commits: false,
            holds_branch: false,
            state: detached::DetachedState::Running,
            verdict: None,
            output: None,
            commit_id: None,
            reason: "its carrier cannot suspend".into(),
            lost_evidence: None,
            created_ms: 1,
            settled_ms: None,
            notified_ms: None,
            settlement: Some(
                PersistedSettlement::for_test(None, None, None).publishing_to_for_test(
                    "p",
                    std::path::Path::new("/repo"),
                    std::path::Path::new("/store"),
                    "feature",
                    "bound-head",
                ),
            ),
            waiting_on: None,
            late_report: None,
            published_ms: None,
            notice_undeliverable: None,
            number: None,
            owner_home: None,
        },
    )
    .await
    .unwrap();
    assert!(detached::live_control(id).is_none());
    park(
        &db,
        "stale-inline-snapshot",
        id,
        PersistedSettlement::for_test(None, None, None).publishing_to_for_test(
            "p",
            std::path::Path::new("/repo"),
            std::path::Path::new("/store"),
            "feature",
            "provisional-head",
        ),
    )
    .await;
    let claim = read_claim(&db, id).await.unwrap().unwrap();
    assert_eq!(
        claim.settlement.unwrap().bound_commit_for_test().unwrap(),
        "bound-head",
        "adoption must not publish against the inline wait's filing-time snapshot"
    );
    orch.fleet
        .observe_result_upload(id, "attempt-1", Some(1_000_000));
    let report = cancel_batch(&orch, &db, id, "first", Duration::ZERO).await;
    assert_eq!(report, CancelReport::AlreadySettling);
    detached::record_publication_cancel(&db, id, "second")
        .await
        .unwrap();
    let batch = detached::load(&db, id).await.unwrap().unwrap();
    let note = batch.settlement.unwrap().late_cancel.unwrap();
    assert!(note.contains("by first,"), "{note}");
    assert!(!note.contains("second"), "{note}");
    assert!(batch.reason.contains(&note), "{}", batch.reason);

    let row = adopted(&db, id, &cancelled_outcome(id)).await;
    let sealed = record_settlement(&db, &row, "incarnation", "succeeded", "completed")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sealed, format!("completed\n\nNote: {note}."));
    db.execute(
            "UPDATE run_batch_detached SET settlement_json=json_remove(settlement_json,'$.late_cancel') WHERE request_id=?1",
            params![id],
        )
        .await
        .unwrap();
    detached::record_publication_cancel(&db, id, "after-seal")
        .await
        .unwrap();
    let unchanged = db
            .query_opt_text(
                "SELECT json_extract(settlement_json,'$.late_cancel') FROM run_batch_detached WHERE request_id=?1",
                params![id],
            )
            .await
            .unwrap();
    assert_eq!(unchanged, None);
}
#[tokio::test]
async fn a_no_live_mid_command_cancel_names_its_principal_in_the_adopted_result() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = fixture(root.path()).await;
    crate::unit_defaults(&orch);
    let id = "adopted-mid-command-cancel";
    park(
        &db,
        "wait-cancel",
        id,
        PersistedSettlement::for_test(Some("commit it"), None, None),
    )
    .await;
    let first = DurableCancel {
        by: "operator".into(),
        at_ms: 0,
    };
    detached::testing::record_cancel(&db, id, &first)
        .await
        .unwrap();
    detached::testing::record_cancel(&db, id, &DurableCancel::now("second"))
        .await
        .unwrap();
    let record = durable_suspend::pending_run_batch_wait(&db, id)
        .await
        .unwrap()
        .unwrap();
    let Condition::RunBatch {
        settlement: Some(settlement),
        ..
    } = record.condition
    else {
        panic!("the existing settlement must remain intact");
    };
    assert_eq!(settlement.cancelled, Some(first));

    let row = adopted(&db, id, &cancelled_outcome(id)).await;
    let Ok((_, _)) = settle(&orch, &db, &row).await else {
        panic!("an adopted cancelled answer settles");
    };
}
#[tokio::test]
async fn a_live_mid_command_cancel_is_recorded_on_its_durable_settlement() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = fixture(root.path()).await;
    crate::unit_defaults(&orch);
    let id = "adopted-live-mid-command";
    park(
        &db,
        "wait-live-cancel",
        id,
        PersistedSettlement::for_test(Some("commit it"), None, None),
    )
    .await;
    let control = BatchControl::with_request_id(id, true);
    let _live = detached::LiveBatch::claim(&control);
    let report = cancel_batch(&orch, &db, id, "operator", Duration::ZERO).await;
    assert_eq!(report, CancelReport::Stopped { settled: false });
    let record = durable_suspend::pending_run_batch_wait(&db, id)
        .await
        .unwrap()
        .unwrap();
    let Condition::RunBatch {
        settlement: Some(settlement),
        ..
    } = record.condition
    else {
        panic!("the existing settlement must remain intact");
    };
    assert_eq!(settlement.cancelled, control.cancelled());
    assert_eq!(settlement.cancelled.unwrap().by, "operator");
    assert_eq!(settlement.late_cancel, None);
}
