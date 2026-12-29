use cairn_core::internal::fleet::DispatchFleetExt as _;
use cairn_core::internal::fleet::TestingFleetExt as _;
use cairn_core::runs::batches::ledger::testing::*;
use cairn_core::runs::batches::ledger::*;
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;
use std::time::Duration;
use tokio::sync::mpsc;

#[tokio::test]
async fn progress_of_a_batch_that_outlived_its_runner_is_followed() {
    use cairn_common::batch_progress::{BatchItemProgress, ProgressFields, ProgressSnapshot};
    use cairn_common::executor_protocol::{ExecutorMessage, MachineSample};
    use cairn_common::wire_vocabulary::Measurement;

    let orch = cairn_core::runs::batches::testing::env().await;
    crate::unit_defaults(&orch);
    let db = orch.db.local.clone();
    testing::seed(&db, "survivor", "tool", "job-1", "run-1", "p", 100).await;
    let now = chrono::Utc::now().timestamp_millis() as u64;
    let stored_row = serde_json::json!([
        {"item":0,"live":true,"receivedAtMs":50,
         "snapshot":{"phase":"prefill","current":2,"metrics":{"loss":0.8},"writtenAtUnixMs":now - 6_000,"sampledAtUnixMs":now - 5_000},
         "series":{"originUnixMs":now - 11_000,"seq":2,"stride":1,"t":[0,5],"n":[1,2],"y":{"loss":[0.9,0.8]}}},
        {"item":1,"live":false,"receivedAtMs":50,"snapshot":{"phase":"done","writtenAtUnixMs":1,"sampledAtUnixMs":2}}
    ]);
    db.execute(
            "UPDATE run_batch_requests SET progress_json=?2, pinned_metrics_json=?3 WHERE request_id=?1",
            params!["survivor", stored_row.to_string(), r#"{"0":["loss"],"1":[]}"#],
        )
        .await
        .unwrap();
    let _frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
    let generation = orch.fleet.link_generation("exec-a").unwrap();
    orch.fleet.handle_executor_message(
        "exec-a",
        generation,
        ExecutorMessage::MachineSampled {
            sample: MachineSample {
                live_usage: Measurement::measured(now, Vec::new()),
                batch_progress: vec![BatchItemProgress {
                    request_id: "survivor".into(),
                    attempt_id: "a".into(),
                    stream_id: "tool:0".into(),
                    snapshot: ProgressSnapshot {
                        fields: ProgressFields {
                            phase: Some("prefill".into()),
                            current: Some(3),
                            total: Some(9),
                            metrics: [("loss".to_owned(), 0.7)].into(),
                            ..Default::default()
                        },
                        written_at_unix_ms: now - 1_000,
                        sampled_at_unix_ms: now,
                    },
                }],
                ..MachineSample::default()
            },
        },
    );
    assert_eq!(orch.fleet.reported_progress_requests(), ["survivor"]);

    start_progress_followers(&orch);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let live = loop {
        if let Some(live) = cairn_core::runs::batches::progress::live("survivor") {
            break live;
        }
        assert!(tokio::time::Instant::now() < deadline, "never followed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(live.len(), 2);
    assert!(live[0].live);
    assert_eq!(live[0].item, 0);
    assert_eq!(live[0].snapshot.fields.phase.as_deref(), Some("prefill"));
    assert!(
        !live[1].live,
        "the item that ended before the restart stays ended"
    );
    assert_eq!(live[1].snapshot.fields.phase.as_deref(), Some("done"));
    let stored = db
        .query_opt(
            "SELECT progress_json FROM run_batch_requests WHERE request_id='survivor'",
            (),
            |row| row.opt_text(0),
        )
        .await
        .unwrap()
        .flatten()
        .expect("the follower persisted it");
    assert!(stored.contains("\"phase\":\"prefill\""), "{stored}");
    assert!(stored.contains("\"phase\":\"done\""), "{stored}");
    let series = cairn_core::runs::batches::progress::item_series("survivor", 0, Some(&stored))
        .expect("the follower kept the stored series");
    assert_eq!(series.seq, 3, "{stored}");
    assert_eq!(
        series.x,
        [1, 2, 3],
        "the follower appended rather than restarting"
    );
    assert_eq!(series.metrics["loss"], [Some(0.9), Some(0.8), Some(0.7)]);
    assert!(!takes_writer("survivor"));
    let pins = db
        .query_one(
            "SELECT pinned_metrics_json FROM run_batch_requests WHERE request_id='survivor'",
            (),
            |row| row.opt_text(0),
        )
        .await
        .unwrap();
    assert_eq!(pins.as_deref(), Some(r#"{"0":["loss"],"1":[]}"#));
}

#[tokio::test]
async fn only_a_durable_end_ends_a_followed_batch() {
    let orch = cairn_core::runs::batches::testing::env().await;
    crate::unit_defaults(&orch);
    let db = orch.db.local.clone();
    assert_eq!(batch_ended(&db, "unknown").await, Ok(None));
    for (id, ending) in [
            ("silent", None),
            ("detached-call", Some("UPDATE run_batch_requests SET \"end\"='detached' WHERE request_id='detached-call'")),
            ("answered", Some("UPDATE run_batch_requests SET \"end\"='answered' WHERE request_id='answered'")),
            ("detached-settled", Some("INSERT INTO run_batch_detached (request_id, job_id, run_id, state, reason, created_ms) VALUES ('detached-settled', 'job-1', 'run-1', 'settled', 'r', 1)")),
            ("adopted", Some("INSERT INTO run_batch_adopted_outcomes (request_id, attempt_id, job_id, executor_id, machine, outcome_json, received_ms) VALUES ('adopted', 'a', 'job-1', 'e', 'm', '{}', 1)")),
        ] {
            testing::seed(&db, id, &format!("tool-{id}"), "job-1", "run-1", "p", 100).await;
            if let Some(sql) = ending {
                db.execute(sql, ()).await.unwrap();
            }
            let ended = !matches!(id, "silent" | "detached-call");
            assert_eq!(batch_ended(&db, id).await, Ok(Some(ended)), "{id}");
        }
}

#[tokio::test]
async fn an_unreadable_record_is_an_error_not_an_answer() {
    let orch = cairn_core::runs::batches::testing::env().await;
    crate::unit_defaults(&orch);
    let db = orch.db.local.clone();
    testing::seed(&db, "garbled", "tool-g", "job-1", "run-1", "p", 100).await;
    db.execute(
        "UPDATE run_batch_requests SET progress_json='[{not json' WHERE request_id='garbled'",
        (),
    )
    .await
    .unwrap();
    assert!(stored_progress(&db, "garbled").await.is_err());
    assert_eq!(stored_progress(&db, "absent").await, Ok(Vec::new()));
    db.execute(
        "ALTER TABLE run_batch_requests RENAME TO run_batch_requests_away",
        (),
    )
    .await
    .unwrap();
    assert!(batch_ended(&db, "garbled").await.is_err());
    assert!(stored_progress(&db, "garbled").await.is_err());
}

#[tokio::test]
async fn item_callbacks_record_the_first_start_without_a_machine_snapshot() {
    let orch = cairn_core::runs::batches::testing::env().await;
    crate::unit_defaults(&orch);
    let db = orch.db.local.clone();
    testing::seed(&db, "resident", "tool", "job-1", "run-1", "p", 100).await;
    assert!(orch.executing_command("resident").is_none());
    let (tx, rx) = mpsc::unbounded_channel();
    tx.send(Write::Look { started_ms: 200 }).unwrap();
    tx.send(Write::Look { started_ms: 300 }).unwrap();
    tx.send(Write::End {
        end: End::Answered,
        detail: None,
        output_bytes: None,
        at_ms: 400,
    })
    .unwrap();
    drop(tx);
    write_ledger(orch.clone(), db.clone(), "resident".into(), rx).await;
    let row = db
            .query_one(
                "SELECT started_ms, executor_id, ended_ms FROM run_batch_requests WHERE request_id='resident'",
                (),
                |row| Ok((row.i64(0)?, row.opt_text(1)?, row.i64(2)?)),
            )
            .await
            .unwrap();
    assert_eq!(row, (200, None, 400));
    for sampled_start in [150, 250, 0] {
        record_execution(
            &db,
            "resident",
            &Execution {
                started_ms: sampled_start,
                ..Execution::default()
            },
        )
        .await
        .unwrap();
        let started_ms = db
            .query_one(
                "SELECT started_ms FROM run_batch_requests WHERE request_id='resident'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(started_ms, 150);
    }

    testing::seed(&db, "sampled", "tool", "job-1", "run-1", "p", 100).await;
    record_execution(
        &db,
        "sampled",
        &Execution {
            started_ms: 150,
            ..Execution::default()
        },
    )
    .await
    .unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    tx.send(Write::Look { started_ms: 200 }).unwrap();
    drop(tx);
    write_ledger(orch, db.clone(), "sampled".into(), rx).await;
    let started_ms = db
        .query_one(
            "SELECT started_ms FROM run_batch_requests WHERE request_id='sampled'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(started_ms, 150);
}

#[tokio::test]
async fn inline_process_result_is_durable_without_a_detached_record() {
    use cairn_common::executor_protocol::{CellExecutionMeta, ProcessBatchItemOutcome};

    let orch = cairn_core::runs::batches::testing::env().await;
    crate::unit_defaults(&orch);
    let db = orch.db.local.clone();
    let commit = "b313e89820c1bcd0b3cfa35cca3e4522feefda43";
    let result_ms = 1_798_262_900_123_i64;
    let metadata: CellExecutionMeta = serde_json::from_value(serde_json::json!({
        "slotId": "cell", "cellEpoch": 1, "startedAtUnixMs": 100,
        "finishedAtUnixMs": result_ms, "checkoutCommit": commit
    }))
    .unwrap();
    let ok: ProcessBatchItemOutcome = serde_json::from_value(serde_json::json!({
        "header": "shell", "body": "failed", "succeeded": true, "suspended": false,
        "exitCode": 0, "startedAtUnixMs": 100, "finishedAtUnixMs": 101, "durationMs": 1
    }))
    .unwrap();
    let failed = ProcessBatchItemOutcome {
        body: "succeeded".into(),
        succeeded: false,
        exit_code: Some(1),
        ..ok.clone()
    };
    let suspended = ProcessBatchItemOutcome {
        suspended: true,
        ..ok.clone()
    };

    for (id, items, count, expected) in [
        ("ok", vec![ok.clone()], 1, Some("succeeded")),
        ("failed", vec![failed], 2, Some("failed")),
        ("partial", vec![ok], 2, None),
        ("suspended", vec![suspended], 1, None),
        ("missing", vec![], 1, None),
    ] {
        testing::seed(&db, id, id, "job-1", "run-1", "p", 100).await;
        let ledger = Ledger::default();
        let (tx, rx) = mpsc::unbounded_channel();
        attach(&ledger, tx);
        let mut metadata = metadata.clone();
        if id == "failed" {
            metadata.checkout_commit = None;
        }
        db.execute(
            "UPDATE run_batch_requests SET item_count=?2 WHERE request_id=?1",
            params![id, count],
        )
        .await
        .unwrap();
        record_process_result(&ledger, &items, &metadata);
        ledger.end(End::Answered, None, None);
        drop(ledger);
        write_ledger(orch.clone(), db.clone(), id.into(), rx).await;
        let row = db
                .query_one(
                    "SELECT result_outcome, ran_commit, result_ms, \"end\" FROM run_batch_requests WHERE request_id=?1",
                    params![id],
                    |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_i64(2)?, row.text(3)?)),
                )
                .await
                .unwrap();
        assert_eq!(
            row,
            (
                expected.map(str::to_owned),
                (id == "ok").then(|| commit.to_owned()),
                expected.map(|_| result_ms),
                "answered".to_owned()
            ),
            "{id}"
        );
    }
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM run_batch_detached", ())
            .await
            .unwrap(),
        Some(0)
    );
}

#[tokio::test]
async fn a_stated_batch_records_its_statement_charge_and_hold() {
    use cairn_common::executor_protocol::{
        CellCommandClass, ResourceReservation, StatedAdmission, StatedReservation,
    };
    const GIB: i64 = 1 << 30;
    let orch = cairn_core::runs::batches::testing::env().await;
    crate::unit_defaults(&orch);
    let db = orch.db.local.clone();
    let replay = |id: &'static str, writes: &dyn Fn(&Ledger)| {
        let ledger = Ledger::default();
        let (tx, rx) = mpsc::unbounded_channel();
        attach(&ledger, tx);
        writes(&ledger);
        drop(ledger);
        write_ledger(orch.clone(), db.clone(), id.into(), rx)
    };
    let row = |id: &'static str| {
        db.query_one(
            "SELECT stated_class, stated_floor_bytes, stated_exclusive, reserved_memory_bytes, \
                 alone_waited_ms, hold_claimed_ms IS NOT NULL, hold_released_ms IS NOT NULL \
                 FROM run_batch_requests WHERE request_id=?1",
            (id.to_string(),),
            |row| {
                Ok((
                    row.opt_text(0)?,
                    row.opt_i64(1)?,
                    row.opt_i64(2)?,
                    row.opt_i64(3)?,
                    row.opt_i64(4)?,
                    row.i64(5)? == 1,
                    row.i64(6)? == 1,
                ))
            },
        )
    };
    let reservation = |exclusive| ResourceReservation {
        memory_bytes: 18 << 30,
        measured_peak_bytes: Some(12 << 30),
        cargo_worker_demand_bytes: None,
        stated: Some(StatedReservation {
            floor_bytes: Some(18 << 30),
            exclusive,
        }),
        ..ResourceReservation::default()
    };

    testing::seed(&db, "alone", "tool", "job-1", "run-1", "p", 100).await;
    replay("alone", &|ledger| {
        ledger.describe(Description {
            stated: Some(StatedAdmission {
                class: Some(CellCommandClass::ReleaseBuild),
                memory_bytes: Some(18 << 30),
                exclusive: true,
            }),
            ..Description::default()
        });
        testing::claimed(ledger, &reservation(true));
        testing::released(ledger, Some(1));
        testing::claimed(ledger, &reservation(true));
    })
    .await;
    let statement = (Some("releaseBuild".to_string()), Some(18 * GIB), Some(1));
    let (class, floor, exclusive, reserved, waited, claimed, released) =
        row("alone").await.unwrap();
    assert_eq!((class, floor, exclusive), statement);
    assert_eq!(
        (reserved, waited, claimed, released),
        (Some(18 * GIB), None, true, false)
    );
    replay("alone", &|ledger| testing::released(ledger, Some(4_000))).await;
    let (.., waited, claimed, released) = row("alone").await.unwrap();
    assert_eq!((waited, claimed, released), (Some(4_000), true, true));

    testing::seed(&db, "floor", "tool", "job-1", "run-1", "p", 100).await;
    replay("floor", &|ledger| {
        ledger.describe(Description {
            stated: Some(StatedAdmission {
                memory_bytes: Some(18 << 30),
                ..StatedAdmission::default()
            }),
            ..Description::default()
        });
        testing::claimed(ledger, &reservation(false));
        testing::released(ledger, None);
    })
    .await;
    assert_eq!(
        row("floor").await.unwrap(),
        (
            None,
            Some(18 * GIB),
            None,
            Some(18 * GIB),
            None,
            false,
            false
        )
    );
}

#[tokio::test]
async fn chart_pins_are_filed_by_item_and_survive_progress_flush() {
    let orch = cairn_core::runs::batches::testing::env().await;
    crate::unit_defaults(&orch);
    let db = &orch.db.local;
    let input = serde_json::json!({
        "commands": [
            {"command": "true"},
            {"command": "true", "pinned_metrics": []},
            {"command": "true", "pinned_metrics": ["rate", "loss"]}
        ]
    });
    let payload = serde_json::from_value(input.clone()).unwrap();
    testing::seed(db, "legacy", "old", "job-1", "run-1", "p", 100).await;
    testing::seed_recorded(
        db,
        "pins",
        "new",
        "job-1",
        "run-1",
        "p",
        100,
        Recorded::of(&payload, &input, None),
    )
    .await;
    for (id, expected) in [
        ("legacy", None),
        ("pins", Some(r#"{"1":[],"2":["rate","loss"]}"#)),
    ] {
        record_progress(db, id, "[]").await.unwrap();
        let pins = db
            .query_one(
                "SELECT pinned_metrics_json FROM run_batch_requests WHERE request_id=?1",
                (id.to_owned(),),
                |row| row.opt_text(0),
            )
            .await
            .unwrap();
        assert_eq!(pins.as_deref(), expected);
    }
}

#[tokio::test]
async fn receipt_records_the_batch_it_runs_without_its_commit() {
    use cairn_core::runs::batches::types::{RunPatch, RunPayload};
    let orch = cairn_core::runs::batches::testing::env().await;
    crate::unit_defaults(&orch);
    let db = orch.db.local.clone();
    let payload: RunPayload = serde_json::from_value(serde_json::json!({
        "commands": [{"code": "print(rows[1])", "interpreter": "python"}],
        "commit_msg": "m",
        "conflict_markers_reason": "r",
        "branch": "main"
    }))
    .unwrap();
    let input = serde_json::json!({"from": "cairn:~/batches/1", "patch": []});
    let patches = [RunPatch {
        old_string: "rows[0]".into(),
        new_string: "rows[1]".into(),
        replace_all: None,
        item: None,
    }];
    let recorded = Recorded::of(&payload, &input, Some((Some("source"), &patches)));
    testing::seed_recorded(&db, "rerun", "tool", "job-1", "run-1", "p", 100, recorded).await;
    let StoredPayload::Stored {
        payload: stored,
        patches: applied,
    } = load_payload(&db, "rerun").await.unwrap()
    else {
        panic!("payload stored");
    };
    assert_eq!(stored.commit_msg, None);
    assert_eq!(stored.conflict_markers_reason, None);
    assert_eq!(stored.branch.as_deref(), Some("main"));
    assert_eq!(stored.commands[0].code.as_deref(), Some("print(rows[1])"));
    assert_eq!(applied, patches);
    let (replayed_from, input_bytes) = db
        .query_one(
            "SELECT replayed_from, input_bytes FROM run_batch_requests WHERE request_id='rerun'",
            (),
            |row| Ok((row.opt_text(0)?, row.i64(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(replayed_from.as_deref(), Some("source"));
    assert_eq!(input_bytes, input.to_string().len() as i64);

    let huge: RunPayload = serde_json::from_value(serde_json::json!({
        "commands": [{"command": "x".repeat(PAYLOAD_CAP_BYTES)}]
    }))
    .unwrap();
    let recorded = Recorded::of(&huge, &serde_json::json!({}), None);
    testing::seed_recorded(&db, "huge", "tool", "job-1", "run-1", "p", 100, recorded).await;
    assert!(matches!(
        load_payload(&db, "huge").await.unwrap(),
        StoredPayload::OverCap { bytes } if bytes > PAYLOAD_CAP_BYTES as i64
    ));
    assert!(matches!(
        load_payload(&db, "nothing").await.unwrap(),
        StoredPayload::Absent
    ));

    use cairn_db::storage::quarantine::{quarantine, QuarantineSet, RUN_BATCH_PAYLOAD_SINK};
    quarantine().install_for(
        db.path(),
        QuarantineSet::from_entries([(
            RUN_BATCH_PAYLOAD_SINK.to_string(),
            "rerun".to_string(),
            "incident-1".to_string(),
        )]),
    );
    let withheld = load_payload(&db, "rerun").await.unwrap();
    quarantine().install_for(db.path(), QuarantineSet::default());
    assert!(
        matches!(&withheld, StoredPayload::Withheld { incident } if incident == "incident-1"),
        "{withheld:?}"
    );
    assert!(
        db.query_opt_i64(
            "SELECT payload_bytes FROM run_batch_payloads WHERE request_id='rerun'",
            ()
        )
        .await
        .unwrap()
        .is_some(),
        "the row stays for forensics"
    );
}

#[test]
fn a_declared_timeout_sums_in_order_and_takes_the_longest_together() {
    assert_eq!(declared_timeout_ms(&[Some(10), Some(20)], true), Some(30));
    assert_eq!(declared_timeout_ms(&[Some(10), Some(20)], false), Some(20));
    assert_eq!(declared_timeout_ms(&[Some(10), None], true), None);
    assert_eq!(declared_timeout_ms(&[], true), None);
}
#[test]
fn an_execution_reads_cores_as_milli_and_the_first_pid() {
    let request: cairn_common::executor_protocol::ExecutingCellRequest =
        serde_json::from_value(serde_json::json!({
            "executorId": "exec-1",
            "slotId": "cell-1",
            "requestId": "r",
            "attemptId": "a",
            "startedAtUnixMs": 1000,
            "processIds": [4242, 4243],
            "liveUsage": {
                "windowCpuMs": 3000,
                "windowMs": 2000,
                "residentBytes": 1024,
                "measuredAtUnixMs": 5000,
                "quality": "sampled"
            }
        }))
        .unwrap();
    let execution = Execution::of("bginf-sp1".into(), 3, &request);
    assert_eq!(execution.cpu_milli, Some(1500));
    assert_eq!(execution.pid, Some(4242));
    assert_eq!(execution.cell_id.as_deref(), Some("cell-1"));
    assert_eq!(execution.resident_bytes, Some(1024));
    assert_eq!(execution.measured_ms, Some(5000));
    assert_eq!(execution.generation, Some(3));
}
