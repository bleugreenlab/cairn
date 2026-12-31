use cairn_core::internal::fleet::TestingFleetExt as _;
use cairn_core::runs::batches::detached::testing::*;
use cairn_core::runs::batches::detached::*;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_workflow::advancement::recompute::INLINE_CAPTURE;

#[tokio::test(flavor = "current_thread")]
async fn listing_live_batches_reads_only_the_live_index() {
    let db = db_with_job().await;
    for state in [
        DetachedState::Parked,
        DetachedState::Running,
        DetachedState::Settled,
        DetachedState::Lost,
    ] {
        let row = DetachedBatch {
            request_id: state.as_str().into(),
            ..batch(state, false, None)
        };
        insert(&db, &row).await.unwrap();
    }
    let mut listed: Vec<String> = all_running_unhomed(&db)
        .await
        .unwrap()
        .into_iter()
        .map(|batch| batch.request_id)
        .collect();
    listed.sort();
    assert_eq!(listed, ["parked", "running"]);

    let plan = cairn_core_base::storage::query_plan(&db, &all_running_sql(), vec![]).await;
    assert!(
        plan.contains("run_batch_detached USING INDEX idx_run_batch_detached_running"),
        "{plan}"
    );
}

#[test]
fn a_handle_is_relative_only_beneath_a_home_with_batches() {
    let call = Some(BatchNumber::Call(496));
    for home in [
        "cairn://p/prj/2/1/builder",
        "cairn://p/prj/2/1/builder/task/explore",
        "cairn://p/prj/t/devops",
        "cairn://p/prj/t/devops/task/explore",
    ] {
        assert!(home_has_batches(home), "{home}");
        assert_eq!(
            batch_handle(Some(home), call, "req-1"),
            "cairn:~/calls/496",
            "{home}"
        );
        assert_eq!(
            batch_uri_under(home, call, "req-1"),
            format!("{home}/calls/496")
        );
    }
    for home in [
        "cairn://p/prj/services/svc-1",
        "cairn://p/prj/t/devops/services/monitor",
    ] {
        assert!(!home_has_batches(home), "{home}");
        assert_eq!(
            batch_handle(Some(home), call, "req-1"),
            "cairn://p/prj/requests/req-1",
            "{home}"
        );
        assert_eq!(
            batch_uri_under(home, call, "req-1"),
            "cairn://p/prj/requests/req-1",
            "{home}"
        );
    }
}

#[test]
fn a_batch_without_a_call_is_never_given_a_batch_address() {
    let home = "cairn://p/prj/2/1/builder";
    assert_eq!(
        BatchNumber::of(Some(12), Some(3)),
        Some(BatchNumber::Call(12))
    );
    assert_eq!(
        batch_uri_under(home, BatchNumber::of(None, Some(3)), "req-1"),
        format!("{home}/batches/3"),
        "a batch numbered before calls carried batches keeps its address"
    );
    assert_eq!(
        batch_handle(Some(home), None, "req-1"),
        "cairn://p/prj/requests/req-1"
    );
    assert_eq!(
        batch_uri_under(home, None, "req-1"),
        "cairn://p/prj/requests/req-1"
    );
    assert_eq!(batch_handle(None, None, "req-1"), "cairn:@/requests/req-1");
}

#[test]
fn a_batch_in_preparation_names_its_phase_cell_and_start() {
    use cairn_common::executor_protocol::{PreparationPhase, PreparingCellRequest};
    let since = chrono::DateTime::parse_from_rfc3339("2026-12-04T05:43:39Z")
        .unwrap()
        .timestamp_millis();
    let setup = PreparingCellRequest {
        request_id: "req-1".into(),
        attempt_id: "attempt".into(),
        command: "cargo test".into(),
        cell_id: Some("slot-490".into()),
        phase: PreparationPhase::Setup,
        detail: Some("bun install --frozen-lockfile".into()),
        preparing_since_unix_ms: since as u64,
        phase_since_unix_ms: since as u64 + 8_000,
    };
    let progress = BatchProgress::Preparing {
        on: "local".into(),
        preparation: setup.clone(),
    };
    assert_eq!(
            progress.describe(since + 292_000),
            "preparing on `local` since 05:43:39 UTC (4m 52s); no command has started: \
             running project setup in cell `slot-490` (`bun install --frozen-lockfile`), for 4m 44s"
        );
    assert_eq!(
        progress.stage(),
        "preparing on local (running project setup)"
    );

    let cold = BatchProgress::Preparing {
        on: "local".into(),
        preparation: PreparingCellRequest {
            cell_id: None,
            phase: PreparationPhase::Materializing,
            detail: Some("from nothing: the clone from slot-429 was declined".into()),
            phase_since_unix_ms: since as u64,
            ..setup
        },
    };
    assert_eq!(
        cold.describe(since + 5_000),
        "preparing on `local` since 05:43:39 UTC (5s); no command has started: \
             materializing a cell: from nothing: the clone from slot-429 was declined, for 5s"
    );
    assert_eq!(
        LiveState::Preparing { on: "local".into() }.sentence(),
        "`local` is preparing it; none of its commands has started yet"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn cancellation_request_survives_until_report_without_relabelling_success() {
    let orch = orch_with_job().await;
    crate::unit_defaults(&orch);
    let db = &orch.db.local;
    let mut row = running("cancel-attribution");
    row.settlement = Some(cairn_core::runs::batches::PersistedSettlement::for_test(
        None, None, None,
    ));
    insert(db, &row).await.unwrap();
    insert(db, &running("captured")).await.unwrap();
    let by = "cairn://p/cairn/t/execution (reason: stuck placement)";
    let first = cairn_core::runs::batches::DurableCancel {
        by: by.into(),
        at_ms: 0,
    };
    for id in ["cancel-attribution", "captured"] {
        record_cancel(db, id, &first).await.unwrap();
        record_cancel(
            db,
            id,
            &cairn_core::runs::batches::DurableCancel::now("operator"),
        )
        .await
        .unwrap();
    }
    let stale = serde_json::to_string(&row.settlement).unwrap();
    note_on_settlement(
        db,
        "cancel-attribution",
        SettlementNote::LateCancel("first late cancel".into()),
    )
    .await
    .unwrap();
    assert!(bind_granted(db, "cancel-attribution", true, &stale)
        .await
        .unwrap());
    let bound = load(db, "cancel-attribution").await.unwrap().unwrap();
    assert_eq!(
        bound.settlement.as_ref().unwrap().cancelled.as_ref(),
        Some(&first)
    );
    assert_eq!(
        bound.settlement.as_ref().unwrap().late_cancel.as_deref(),
        Some("first late cancel")
    );
    discard_granted(&orch, db, "cancel-attribution", &stale)
        .await
        .unwrap();
    let restored = load(db, "cancel-attribution").await.unwrap().unwrap();
    assert_eq!(restored.state, DetachedState::Parked);
    assert_eq!(
        restored.settlement.as_ref().unwrap().cancelled.as_ref(),
        Some(&first)
    );
    assert_eq!(
        restored.settlement.as_ref().unwrap().late_cancel.as_deref(),
        Some("first late cancel")
    );
    let bare: Vec<Option<String>> = db
        .query_all(
            "SELECT settlement_json FROM run_batch_detached WHERE request_id='captured'",
            (),
            |row| row.opt_text(0),
        )
        .await
        .unwrap();
    assert_eq!(bare, vec![None]);
    assert_eq!(
        attributed_result(db, "captured", "it was cancelled", "stopped")
            .await
            .unwrap(),
        "stopped"
    );
    record_snapshot(
        db,
        "cancel-attribution",
        &cairn_core::runs::batches::SnapshotAttribution {
            ran_commit: "abc123".into(),
            branch: "agent/test".into(),
            current_commit: Some("abc123".into()),
            requested_commit: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        attributed_result(db, "cancel-attribution", "it passed", "success")
            .await
            .unwrap(),
        "success"
    );
    let text = attributed_result(db, "cancel-attribution", "it was cancelled", "stopped")
        .await
        .unwrap();
    settle_answered_inline(&orch, db, "cancel-attribution", "it was cancelled", &text).await;
    let batch = load(db, "cancel-attribution").await.unwrap().unwrap();
    assert_eq!(
        batch.settlement.as_ref().and_then(|s| s.cancelled.clone()),
        Some(first)
    );
    assert!(notices(db).await.is_empty());
}
async fn notices(db: &LocalDb) -> Vec<String> {
    cairn_core::messages::side_channel::peek_pending_side_channel_for_job_async(db, "job")
        .await
        .unwrap()
        .iter()
        .map(|notice| notice.render())
        .collect()
}

async fn waiting(db: &LocalDb, job_id: &str) -> Vec<String> {
    db.query_all(
            "SELECT source_kind FROM suppressed_wakes WHERE job_id=?1 AND delivered_at IS NULL ORDER BY id",
            params![job_id.to_string()],
            |row| row.text(0),
        )
        .await
        .unwrap()
}

async fn leave_waiting(db: &LocalDb, job_id: &str, request_id: &str) {
    let batch = DetachedBatch {
        job_id: job_id.into(),
        ..running(request_id)
    };
    insert(db, &batch).await.unwrap();
    let settled = Finish::Settled {
        verdict: "succeeded",
        output: "kept output",
        commit_id: None,
    };
    finish(db, request_id, settled, true)
        .await
        .unwrap()
        .expect("it was running");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ended_jobs_notices_are_settled_once_and_never_wake_it() {
    let orch = orch_with_job().await;
    crate::unit_defaults(&orch);
    let db = orch.db.local.clone();
    db.execute_script(
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES('i-merged','p',2,'M','merged','active','none',1,1);
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
               VALUES('e-old','r','i','p','running',1,1,'superseded');
             INSERT INTO jobs(id, project_id, issue_id, execution_id, status, current_session_id, created_at, updated_at)
               VALUES('ended-complete','p','i',NULL,'complete','s-complete',1,1),
                     ('ended-cancelled','p','i',NULL,'cancelled',NULL,1,1),
                     ('ended-merged','p','i-merged',NULL,'running','s-merged',1,1),
                     ('ended-superseded','p','i','e-old','running',NULL,1,1);
             INSERT INTO sessions(id, job_id, backend, status, terminal_reason, sequence, created_at, updated_at)
               VALUES('s-complete','ended-complete','claude','closed','node_removed',1,1,1),
                     ('s-merged','ended-merged','claude','closed','issue_merged',1,1,1);",
        )
        .await
        .unwrap();
    let jobs = [
        ("ended-complete", "its session is closed"),
        ("ended-cancelled", "it is cancelled"),
        ("ended-merged", "its session is closed"),
        ("ended-superseded", "its execution was superseded"),
    ];
    for (job, _) in jobs {
        leave_waiting(&db, job, &format!("req-{job}")).await;
    }
    db.write(|c| {
        Box::pin(async move {
            queue_notice_as(
                c,
                &late_notice_id("req-ended-complete"),
                "ended-complete",
                "req-ended-complete",
                "a late result",
                chrono::Utc::now().timestamp(),
                None,
            )
            .await
        })
    })
    .await
    .unwrap();
    assert_eq!(waiting(&db, "ended-complete").await.len(), 2);

    sweep_unreported(&orch).await;
    let mut settled = Vec::new();
    for (job, reason) in jobs {
        let row = load(&db, &format!("req-{job}")).await.unwrap().unwrap();
        let notice = row.notice_undeliverable.expect(job);
        assert_eq!(notice.reason, reason, "{job}");
        settled.push(notice);
    }
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    for _ in 0..3 {
        sweep_unreported(&orch).await;
    }
    for ((job, _), first) in jobs.into_iter().zip(settled) {
        let row = load(&db, &format!("req-{job}")).await.unwrap().unwrap();
        assert_eq!(row.notice_undeliverable, Some(first), "{job}");
        assert_eq!(row.state, DetachedState::Settled, "{job}");
        assert_eq!(row.output.as_deref(), Some("kept output"), "{job}");
        assert!(waiting(&db, job).await.is_empty(), "{job}");
        assert_eq!(nudges(job), vec![], "{job}");
    }

    insert(
        &db,
        &DetachedBatch {
            job_id: "ended-complete".into(),
            ..running("req-fresh")
        },
    )
    .await
    .unwrap();
    assert!(settle_and_deliver(&orch, &db, "req-fresh", "succeeded", "fresh").await);
    let fresh = load(&db, "req-fresh").await.unwrap().unwrap();
    assert!(fresh.notice_undeliverable.is_some());
    assert_eq!(nudges("ended-complete"), vec![]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_jobs_notice_waits_out_a_closed_session_and_a_hold() {
    use cairn_core::messages::delivery::NudgeOutcome;
    let orch = orch_with_job().await;
    crate::unit_defaults(&orch);
    let db = orch.db.local.clone();
    db.execute_script(
            "INSERT INTO jobs(id, project_id, issue_id, node_name, uri_segment, status, current_session_id, created_at, updated_at)
               VALUES('live-rotating','p','i','rotating','rotating','running','s-old',1,1),
                     ('live-held','p','i','held','held','pending','s-held',1,1);
             INSERT INTO sessions(id, job_id, backend, status, terminal_reason, sequence, created_at, updated_at)
               VALUES('s-old','live-rotating','claude','closed','node_removed',1,1,1),
                     ('s-held','live-held','codex','open',NULL,1,1,1);
             INSERT INTO provider_limit_holds(id, job_id, backend, boundary_source, kind, subject, created_at, updated_at)
               VALUES('hold','live-held','codex','unknown','launch','its codex model',1,1);",
        )
        .await
        .unwrap();
    leave_waiting(&db, "live-rotating", "req-rotating").await;
    leave_waiting(&db, "live-held", "req-held").await;
    for _ in 0..2 {
        sweep_unreported(&orch).await;
    }
    assert_eq!(nudges("live-rotating"), vec![]);
    let held = nudges("live-held");
    assert_eq!(held.len(), 2);
    assert!(
        held.iter()
            .all(|outcome| matches!(outcome, Some(NudgeOutcome::Held(_)))),
        "{held:?}"
    );
    assert_eq!(waiting(&db, "live-rotating").await, vec!["run_batch"]);
    assert_eq!(waiting(&db, "live-held").await, vec!["run_batch"]);

    db.execute_script(
        "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('s-new','live-rotating','claude','open',2,2,2);
             UPDATE jobs SET current_session_id='s-new' WHERE id='live-rotating';
             UPDATE provider_limit_holds SET state='resolved', resolved_at=2 WHERE id='hold';",
    )
    .await
    .unwrap();
    sweep_unreported(&orch).await;
    assert_eq!(nudges("live-rotating").len(), 1);
    let lifted = nudges("live-held");
    assert_eq!(lifted.len(), 3);
    assert!(
        !matches!(lifted[2], Some(NudgeOutcome::Held(_))),
        "{lifted:?}"
    );
    for request_id in ["req-rotating", "req-held"] {
        let row = load(&db, request_id).await.unwrap().unwrap();
        assert_eq!(row.notice_undeliverable, None, "{request_id}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn settling_a_run_batch_notice_leaves_a_durable_wait_notice_queued() {
    let orch = orch_with_job().await;
    crate::unit_defaults(&orch);
    let db = orch.db.local.clone();
    db.execute(
            "INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at) VALUES('mixed','p','i','cancelled',1,1)",
            (),
        )
        .await
        .unwrap();
    leave_waiting(&db, "mixed", "req-mixed").await;
    db.write(|c| {
        Box::pin(async move {
            cairn_core::messages::side_channel::queue_owed_notice(
                c,
                "wait-notice",
                "mixed",
                cairn_core::internal::orchestrator::wakes::SOURCE_KIND_DURABLE_WAIT,
                "wait-1",
                "a wait's result",
                chrono::Utc::now().timestamp(),
            )
            .await
        })
    })
    .await
    .unwrap();
    sweep_unreported(&orch).await;
    assert_eq!(waiting(&db, "mixed").await, vec!["durable_wait"]);
    assert_eq!(nudges("mixed").len(), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn finishing_a_batch_queues_its_notice_in_the_same_write() {
    let orch = orch_with_job().await;
    crate::unit_defaults(&orch);
    let db: &LocalDb = &orch.db.local;
    let mut row = running("req-1");
    row.settlement = Some(cairn_core::runs::batches::PersistedSettlement::for_test(
        None, None, None,
    ));
    insert(db, &row).await.unwrap();
    let attribution = cairn_core::runs::batches::SnapshotAttribution {
        ran_commit: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        branch: "feature".into(),
        current_commit: Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into()),
        requested_commit: None,
    };
    record_snapshot(db, "req-1", &attribution).await.unwrap();
    let (settled, _) = finish(
        db,
        "req-1",
        Finish::Settled {
            verdict: "succeeded",
            output: "ok",
            commit_id: None,
        },
        true,
    )
    .await
    .unwrap()
    .expect("it was running");
    assert!(settled.notified_ms.is_some());
    assert_eq!(notices(db).await, vec![notice_sentence(&settled)]);
    assert_eq!(
        settled
            .settlement
            .as_ref()
            .unwrap()
            .snapshot_attribution
            .as_ref(),
        Some(&attribution),
    );
    assert_eq!(settled.commit_id, None, "input is not a produced commit");

    assert!(finish(db, "req-1", Finish::Lost { evidence: "x" }, true)
        .await
        .unwrap()
        .is_none());
    assert_eq!(notices(db).await.len(), 1);

    insert(db, &running("req-2")).await.unwrap();
    settle_answered_inline(&orch, db, "req-2", "succeeded", "inline").await;
    assert_eq!(
        load(db, "req-2").await.unwrap().unwrap().state,
        DetachedState::Settled
    );
    assert_eq!(
        notices(db).await.len(),
        1,
        "an inline answer owes no notice"
    );

    let mut inline = running("req-parked-inline");
    inline.reason = INLINE_CAPTURE.into();
    insert(db, &inline).await.unwrap();
    settle_after_park(&orch, db, &inline.request_id, "succeeded", "resumed").await;
    assert_eq!(
        notices(db).await.len(),
        1,
        "normal park owes no second delivery"
    );
    assert_eq!(
        load(db, &inline.request_id).await.unwrap().unwrap().state,
        DetachedState::Settled
    );

    let mut transferred = running("req-parked-transferred");
    transferred.reason = INLINE_CAPTURE.into();
    insert(db, &transferred).await.unwrap();
    detach_inline(&orch, db, &transferred.request_id, "its wait was abandoned")
        .await
        .unwrap();
    settle_after_park(&orch, db, &transferred.request_id, "succeeded", "notice").await;
    assert_eq!(
        notices(db).await.len(),
        2,
        "transferred delivery owes one notice"
    );

    insert(db, &running("req-3")).await.unwrap();
    let lost = mark_lost(&orch, db, "req-3", "its machine's enrolment is gone")
        .await
        .unwrap()
        .unwrap();
    assert!(notices(db).await.contains(&notice_sentence(&lost)));
}
#[tokio::test(flavor = "current_thread")]
async fn a_late_result_summary_reads_as_a_sentence_for_every_verdict() {
    let db = db_with_job().await;
    for (index, (verdict, summary)) in [
        ("succeeded", "call 47 succeeded"),
        ("failed", "call 47 failed"),
        ("timed out", "call 47 timed out"),
        ("finished", "call 47 finished"),
        ("lost", "call 47 lost"),
        (
            "suspended on an item's own approval",
            "call 47 suspended on an item's own approval",
        ),
        ("it was cancelled", "call 47 cancelled"),
        (
            "it was cancelled by the operator",
            "call 47 was cancelled by the operator",
        ),
        ("it was never placed", "call 47 was never placed"),
        (
            "it was never placed (waiting for a machine)",
            "call 47 was never placed (waiting for a machine)",
        ),
        ("it could not execute", "call 47 could not execute"),
        ("its outcome is unknown", "call 47: outcome unknown"),
        (
            "its commands ran but their changes could not be published",
            "call 47: changes could not be published",
        ),
        (
            "checkout settlement failed",
            "call 47: checkout settlement failed",
        ),
        ("item 1 failed", "call 47: item 1 failed"),
        ("2 of 3 items failed", "call 47: 2 of 3 items failed"),
        (
            "its machine's enrolment is gone; its commit was discarded",
            "call 47: its machine's enrolment is gone; its commit was discarded",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let request_id = format!("req-{index}");
        let notice_id = late_notice_id(&request_id);
        let row = DetachedBatch {
            request_id: request_id.clone(),
            number: Some(BatchNumber::Call(47)),
            ..batch(DetachedState::Settled, false, None)
        };
        db.write(|c| {
            let (row, request_id, notice_id) = (row.clone(), request_id.clone(), notice_id.clone());
            Box::pin(async move {
                queue_notice_as(
                    c,
                    &notice_id,
                    "job",
                    &request_id,
                    "a late result",
                    chrono::Utc::now().timestamp(),
                    Some((&row, verdict)),
                )
                .await
            })
        })
        .await
        .unwrap();
        let result =
            cairn_core::messages::side_channel::peek_pending_side_channel_for_job_async(&db, "job")
                .await
                .unwrap()
                .into_iter()
                .find(|notice| notice.id == notice_id)
                .and_then(|notice| notice.late_tool_result)
                .expect(verdict);
        assert_eq!(result.summary, summary);
        assert_eq!(result.is_error, verdict != SUCCEEDED_VERDICT, "{verdict}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_detached_batch_still_reports_to_its_job_after_its_idle_process_is_released() {
    for grounds in [
        cairn_core::internal::orchestrator::lifecycle::RetireGrounds::PipePressure,
        cairn_core::internal::orchestrator::lifecycle::RetireGrounds::PipeBudget,
    ] {
        detached_batch_reports_after_release(grounds).await;
    }
}

async fn detached_batch_reports_after_release(
    grounds: cairn_core::internal::orchestrator::lifecycle::RetireGrounds,
) {
    let mut orch = orch_with_job().await;
    crate::unit_defaults(&orch);
    orch.warm_gc = Some(std::sync::Arc::new(
        cairn_core::internal::agent_process::gc::WarmProcessGC::new(6),
    ));
    let db = orch.db.local.clone();
    db.execute_script(
        "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('session','job','claude','open',1,1,1);
             INSERT INTO runs(id, job_id, session_id, status, created_at, updated_at)
               VALUES('run','job','session','live',1,1);
             INSERT INTO job_terminals(id,job_id,session_id,command,status,created_at,slug)
               VALUES('terminal','job','terminal-session','sleep 100','running',1,'dev');",
    )
    .await
    .unwrap();
    insert(&db, &running("req-1")).await.unwrap();
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::test_handle(
        Some("session"),
        Some("job"),
    );
    handle.transition_to_warm();
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run".into(), handle);
    let released =
        cairn_core::internal::orchestrator::lifecycle::retire_unowned_idle(&orch, "run", grounds);
    assert!(released.is_ok(), "{released:?}");

    assert!(settle_and_deliver(&orch, &db, "req-1", "succeeded", "ok").await);
    let settled = load(&db, "req-1").await.unwrap().unwrap();
    assert!(notices(&db).await.contains(&notice_sentence(&settled)));
    for (sql, expected) in [
        ("SELECT status FROM sessions WHERE id='session'", "open"),
        (
            "SELECT status FROM job_terminals WHERE id='terminal'",
            "running",
        ),
    ] {
        assert_eq!(
            db.query_opt_text(sql, ()).await.unwrap().as_deref(),
            Some(expected)
        );
    }
}
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::single_element_loop)]
async fn a_detached_batchs_ending_serves_the_replay_once_no_other_hold_remains() {
    for settled_first in [true] {
        let orch = orch_with_job().await;
        crate::unit_defaults(&orch);
        let db: &LocalDb = &orch.db.local;
        let repo = orch.config_dir.join("repo");
        let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
        std::fs::create_dir_all(&store).unwrap();
        db.execute(
            "UPDATE projects SET repo_path=?1 WHERE id='p'",
            (repo.to_string_lossy().into_owned(),),
        )
        .await
        .unwrap();
        db.execute("UPDATE jobs SET branch='agent/held' WHERE id='job'", ())
            .await
            .unwrap();
        let request = cairn_core::internal::orchestrator::conflict_session::queue_replay_request(
            db,
            "p",
            &store,
            "main",
            "0000",
            "agent/held",
            None,
            false,
            None,
        )
        .await
        .unwrap();
        db.execute(
                "UPDATE jj_reconcile_items SET replay_resolution='unreadable' WHERE replay_request_id=?1",
                (request.id.clone(),),
            )
            .await
            .unwrap();
        for request in ["req-settled", "req-lost"] {
            let mut held = running(request);
            held.commits = true;
            insert(db, &held).await.unwrap();
            assert!(load(db, request).await.unwrap().unwrap().holds_branch);
        }
        let mut published = running("req-published");
        published.commits = true;
        insert(db, &published).await.unwrap();
        db.execute(
            "UPDATE run_batch_detached SET published_ms=1 WHERE request_id='req-published'",
            (),
        )
        .await
        .unwrap();
        let (terminal, released) = finish(
            db,
            "req-published",
            Finish::Lost {
                evidence: "gone after publication",
            },
            false,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(!released, "publication already discharged the branch hold");
        assert!(!terminal.holds_branch);
        assert!(finish(
            db,
            "req-published",
            Finish::Lost {
                evidence: "repeated report"
            },
            false,
        )
        .await
        .unwrap()
        .is_none());
        let mut queued = running("req-ungranted");
        queued.commits = true;
        queued.state = DetachedState::Parked;
        insert(db, &queued).await.unwrap();
        assert!(
            !load(db, "req-ungranted")
                .await
                .unwrap()
                .unwrap()
                .holds_branch
        );
        let pending = || async {
            cairn_core::internal::orchestrator::conflict_session::list_pending_replay_requests(db)
                .await
                .unwrap()
                .len()
        };
        let end_one = |settled: bool| {
            let orch = orch.clone();
            async move {
                let db: &LocalDb = &orch.db.local;
                if settled {
                    assert!(settle_and_deliver(&orch, db, "req-settled", "succeeded", "ok").await);
                } else {
                    assert!(
                        mark_lost(&orch, db, "req-lost", "its machine's enrolment is gone")
                            .await
                            .unwrap()
                            .is_some()
                    );
                }
                let request = if settled { "req-settled" } else { "req-lost" };
                assert!(!load(db, request).await.unwrap().unwrap().holds_branch);
            }
        };

        end_one(settled_first).await;
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(
                pending().await,
                1,
                "a release while another batch holds the branch must leave the replay queued (settled first: {settled_first})"
            );

        end_one(!settled_first).await;
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        while pending().await > 0 {
            assert!(
                    tokio::time::Instant::now() < deadline,
                    "the last hold's release never served the deferred replay (settled first: {settled_first})"
                );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }
}
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_with_an_open_adoption_is_never_written_lost() {
    let orch = orch_with_job().await;
    crate::unit_defaults(&orch);
    let db: &LocalDb = &orch.db.local;
    insert(db, &running("req-1")).await.unwrap();
    db.execute(
            "INSERT INTO run_batch_adopted_outcomes(request_id,attempt_id,job_id,executor_id,machine,outcome_json,state,received_ms) VALUES('req-1','a','job','exec-a','exec-a','{}','publishing',1)",
            (),
        )
        .await
        .unwrap();
    assert!(cancel_unheld(&orch, db, "req-1", "operator")
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        load(db, "req-1").await.unwrap().unwrap().state,
        DetachedState::Running
    );
    assert!(
        settle_and_deliver(&orch, db, "req-1", "succeeded", "ok").await,
        "the adopted result itself still settles it"
    );
}
async fn journal(
    db: &LocalDb,
    request_id: &str,
    incarnation: &str,
    sequence: i64,
    state: &str,
    executor_id: Option<&str>,
) {
    db.execute(
            "INSERT INTO execution_queue(event_id,entry_id,sequence,runner_incarnation,request_id,attempt_id,project_id,state,executor_id,constraints_json,scoring_json,horizon_unix_ms,created_at) VALUES(?1,?2,?3,?4,?5,'attempt','p',?6,?7,'{}','{}',0,?8)",
            params![
                format!("{request_id}:{state}:{sequence}"),
                format!("entry-{request_id}"),
                sequence,
                incarnation,
                request_id,
                state,
                executor_id,
                1_000 + sequence
            ],
        )
        .await
        .unwrap();
}
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_detached_batch_is_judged_by_the_machine_that_claimed_it() {
    let db = std::sync::Arc::new(db_with_job().await);
    let placed_on = |executor_id: &str| {
        Some(cairn_core::runs::batches::PersistedSettlement::for_test(
            None,
            None,
            Some(cairn_core::runs::batches::PlacedOn {
                executor_id: executor_id.into(),
                name: executor_id.into(),
            }),
        ))
    };
    insert(
        &db,
        &DetachedBatch {
            settlement: placed_on("bgsrv-mac"),
            ..running("req-recorded")
        },
    )
    .await
    .unwrap();
    insert(&db, &running("req-journal")).await.unwrap();
    for (sequence, state, executor) in [
        (1, "queued", None),
        (2, "offered", Some("bgsrv-mac")),
        (3, "claimed", Some("bgsrv-mac")),
        (4, "completed", Some("bgsrv-mac")),
    ] {
        journal(&db, "req-journal", "runner-old", sequence, state, executor).await;
    }
    insert(&db, &running("req-host")).await.unwrap();
    insert(&db, &running("req-unclaimed")).await.unwrap();
    journal(&db, "req-unclaimed", "runner-old", 1, "queued", None).await;
    journal(
        &db,
        "req-unclaimed",
        "runner-old",
        2,
        "offered",
        Some("bgsrv-ub2"),
    )
    .await;
    db.execute(
            "INSERT INTO execution_queue_closed_incarnations(runner_incarnation,closed_by,expired_entries,closed_at) VALUES('runner-old','runner-new',1,5000)",
            (),
        )
        .await
        .unwrap();
    insert(
        &db,
        &DetachedBatch {
            settlement: placed_on("bgsrv-ub2"),
            ..running("req-away")
        },
    )
    .await
    .unwrap();

    let orch = orch_with_db(db.clone());
    crate::unit_defaults(&orch);
    let _frames = orch
        .fleet
        .attach_reported_machine_for_test("bgsrv-mac", &[]);
    orch.fleet
        .declare_enrolled_remote("bgsrv-ub2", "bgsrv-ub2", "linux", "x86_64");

    assert_eq!(sweep_unreported(&orch).await, 4);
    let host = load(&db, "req-host").await.unwrap().unwrap();
    assert_eq!(host.state, DetachedState::Lost);
    assert_eq!(host.lost_evidence.as_deref(), Some(RAN_INSIDE_CAIRN));
    assert!(notice_sentence(&host).contains("Cairn restarted before it answered"));
    for id in ["req-recorded", "req-journal"] {
        let row = load(&db, id).await.unwrap().unwrap();
        assert_eq!(row.state, DetachedState::Lost, "{id}");
    }
    let unclaimed = load(&db, "req-unclaimed").await.unwrap().unwrap();
    assert_eq!(unclaimed.state, DetachedState::Lost);

    let away = load(&db, "req-away").await.unwrap().unwrap();
    assert_eq!(away.state, DetachedState::Running);
    let live = live_state(&orch, &away);
    assert_eq!(
        live,
        LiveState::Awaiting {
            machines: vec!["bgsrv-ub2".into()]
        }
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn only_a_loaded_enrolled_list_proves_a_machine_was_removed() {
    let db = std::sync::Arc::new(db_with_job().await);
    let held = DetachedBatch {
        settlement: Some(cairn_core::runs::batches::PersistedSettlement::for_test(
            None,
            None,
            Some(cairn_core::runs::batches::PlacedOn {
                executor_id: "removed-id".into(),
                name: "removed".into(),
            }),
        )),
        ..running("req-removed")
    };
    insert(&db, &held).await.unwrap();
    let orch = orch_with_db(db.clone());
    crate::unit_defaults(&orch);
    orch.fleet.expect_enrolled_remotes();
    let _frames = orch.fleet.attach_reported_machine_for_test("other", &[]);

    assert_eq!(sweep_unreported(&orch).await, 0);
    assert_eq!(
        live_state(&orch, &held),
        LiveState::Awaiting {
            machines: vec!["removed".into()]
        }
    );
    let unheld = live_state(&orch, &running("req-unheld"));
    assert_eq!(unheld, LiveState::LoadingMachines);
    assert!(unheld.sentence().contains("loading its list of machines"));

    orch.fleet.mark_enrolled_remotes_loaded();
    assert_eq!(sweep_unreported(&orch).await, 1);
    let lost = load(&db, "req-removed").await.unwrap().unwrap();
    assert_eq!(lost.state, DetachedState::Lost);
    let evidence = lost.lost_evidence.unwrap();
    assert!(evidence.contains("no longer enrolled"), "{evidence}");
}
#[test]
fn a_listed_completion_settles_with_what_survived() {
    let completion: cairn_common::executor_protocol::CellCompletion =
        serde_json::from_value(serde_json::json!({
            "requestId": "req-1",
            "attemptId": "a",
            "commandClass": "other",
            "command": "cargo test",
            "priority": "reviewCheck",
            "queuedAtUnixMs": 1,
            "finishedAtUnixMs": 2,
            "durationMs": 1,
            "verdict": "failed",
            "failureOutputTail": "test x ... FAILED",
            "servedAtUnixMs": 2
        }))
        .unwrap();
    let (verdict, output) = completion_result(&completion, true);
    assert_eq!(verdict, "failed");
    assert!(output.ends_with("test x ... FAILED"), "{output}");
}
#[test]
fn the_notice_names_the_handle_the_verdict_and_what_it_committed() {
    assert_eq!(
            notice_sentence(&batch(DetachedState::Settled, false, None)),
            "Your run batch 'cargo test' (cairn:@/requests/req-1) finished: succeeded, committed nothing."
        );
    assert_eq!(
            notice_sentence(&batch(
                DetachedState::Settled,
                true,
                Some("0123456789abcdef0123")
            )),
            "Your run batch 'cargo test' (cairn:@/requests/req-1) finished: succeeded, commit 0123456789ab."
        );
    assert_eq!(
            notice_sentence(&batch(DetachedState::Lost, true, None)),
            "Your run batch 'cargo test' (cairn:@/requests/req-1) can no longer report (its machine's enrolment is gone); its outcome is unknown, and the handle shows what was recorded."
        );
}
#[test]
fn an_unsettled_row_reads_where_its_request_stands() {
    let queued = LiveState::Unplaced {
            wait: "waiting to be placed since 2026-11-07T03:46:44Z (360s); `local` declined it (ProjectProvisioning): project p is provisioning for request holder".into(),
        };
    let row = running("req-1");
    assert!(summary_line(&row, "cairn://p/x/1/1/builder", &queued)
        .ends_with("queued, not yet placed on any machine"));
    let refusal = reissue_refusal_text(
        &batch_handle(None, Some(BatchNumber::Call(1)), "req"),
        &queued,
    );
    assert!(
        refusal.contains("already in flight as `cairn:~/calls/1`"),
        "{refusal}"
    );
    assert!(refusal.contains("ProjectProvisioning"), "{refusal}");
    assert!(
        refusal.contains("`cairn:~/calls/1` shows where it stands now"),
        "{refusal}"
    );
    assert!(summary_line(
        &row,
        "cairn://p/x/1/1/builder",
        &LiveState::Placed {
            on: "bgsrv-ub".into()
        }
    )
    .ends_with("running on `bgsrv-ub`"));
    let parked = LiveState::Parked {
        waiting: "waiting for the job's residency on bgsrv-mac: running `batch-1`".into(),
    };
    let refusal = reissue_refusal_text(
        &batch_handle(None, Some(BatchNumber::Call(2)), "req"),
        &parked,
    );
    assert!(
        refusal.contains("already in flight as `cairn:~/calls/2`"),
        "{refusal}"
    );
    assert!(refusal.contains("running `batch-1`"), "{refusal}");
    assert!(refusal.contains("holds no branch"), "{refusal}");
}
#[test]
fn every_handle_text_names_the_batch_wait_for_its_handle() {
    let handle = "cairn://p/x/1/1/builder/batches/4";
    let line = "waitFor:{kind:\"batch\",ref:\"cairn://p/x/1/1/builder/batches/4\"}";
    let queued = LiveState::Placed { on: "m".into() };
    for text in [
        detach_answer_text(handle, "r"),
        detach_answer_parked_text(handle, "r", "waiting for room"),
        steered_answer_text(handle, "system"),
        steered_unplaced_answer_text(handle, "system", "waiting for room"),
        turn_ended_answer_text(handle),
        background_answer_text(handle, "r"),
        reissue_refusal_text(handle, &queued),
    ] {
        assert!(text.contains(line), "{text}");
    }
    assert!(!turn_suspended_answer_text(handle).contains("waitFor"));
}
#[test]
fn the_detach_answer_says_nothing_was_cancelled_and_names_the_handle() {
    assert_eq!(
            detach_answer_text(
                &batch_handle(None, Some(BatchNumber::Call(1)), "req"),
                "the project store was busy past its answer deadline"
            ),
            "This batch is still running. Cairn could not suspend this call (the project store was busy past its answer deadline), so the call answers now instead. Nothing was cancelled. When it settles, Cairn delivers its result to this job as a notice, and you can read it and its whole lifecycle any time at `cairn:~/calls/1`. Do not re-run it. To pause until it settles, wait on it: `run({commands:[{waitFor:{kind:\"batch\",ref:\"cairn:~/calls/1\"}}]})`."
        );
    assert!(
        !cairn_core::runs::batches::records::envelope_reports_run_failure(&detach_answer_text(
            &batch_handle(None, Some(BatchNumber::Call(1)), "req"),
            "x"
        ))
    );
}
#[test]
fn every_detached_ending_releases_its_branch_hold_through_end() {
    // WHY: This source audit uses column-zero closing braces to delimit top-level test modules.
    fn production(source: &str) -> String {
        let mut kept = String::new();
        let mut rest = source;
        while let Some(start) = rest.find("#[cfg(test)]\nmod ") {
            kept.push_str(&rest[..start]);
            let module = &rest[start..];
            let close = module.find("\n}\n").map_or(module.len(), |at| at + 3);
            rest = &module[close..];
        }
        kept.push_str(rest);
        kept
    }
    fn body<'a>(source: &'a str, signature: &str) -> &'a str {
        let start = source
            .find(signature)
            .unwrap_or_else(|| panic!("`{signature}` is not in detached.rs"));
        let rest = &source[start + signature.len()..];
        let close = rest.find("\n}\n").expect("a top-level body ends");
        &rest[..close]
    }
    let own = production(include_str!("../../../../../src/runs/batches/detached.rs"));
    let (before, gated) = own
        .split_once("#[cfg(any(test, feature = \"test-utils\"))]\npub mod testing {")
        .expect("detached.rs has a gated testing module");
    let own = format!("{before}{}", gated.split_once("\n}\n").unwrap().1);
    let state_write = "UPDATE run_batch_detached SET state";
    assert_eq!(own.matches(state_write).count(), 4);
    assert!(body(&own, "async fn finish(").contains(state_write));
    let admission = body(&own, "pub(crate) async fn mark_admitted(");
    assert!(
        admission.contains("SET state='running',") && admission.contains("AND state='parked'"),
        "legacy admission only admits a parked row"
    );
    let binding = body(&own, "pub async fn bind_granted(");
    assert!(binding.contains("SET state='running',") && binding.contains("settlement_json="));
    let rollback = body(&own, "pub(crate) async fn discard_granted(");
    assert!(rollback.contains("SET state='parked',") && rollback.contains("AND state='running'"));
    let release = "base_advance::on_branch_hold_released";
    assert!(body(&own, "async fn end(").contains(release));
    let published = body(&own, "pub(crate) async fn release_published(");
    assert!(
        published.contains(release) && published.contains("AND published_ms IS NULL"),
        "publication releases a hold once, for the row it moved"
    );
    assert_eq!(
        own.matches(&format!("{release}(")).count(),
        3,
        "only ending, publication, and withdrawal release a detached batch's hold"
    );
    assert_eq!(
        own.matches("finish(").count(),
        2,
        "`finish` is called only by `end`"
    );
    assert!(body(&own, "async fn end(").contains("finish(db,"));
    let handlers = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join("cairn-mcp/src/handlers/run");
    let mut others: Vec<(String, String)> = std::fs::read_dir(&handlers)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter_map(|path| {
            let name = path.file_name()?.to_str()?;
            (name.ends_with(".rs") && !name.ends_with("_tests.rs")).then(|| {
                let source = std::fs::read_to_string(&path).unwrap();
                (format!("run/{name}"), production(&source))
            })
        })
        .collect();
    assert!(
        others
            .iter()
            .any(|(name, source)| name == "run/durable.rs" && source.contains("record_detached(")),
        "the scan reaches the handler that detaches a batch"
    );
    others.push((
        "durable_suspend.rs".into(),
        production(include_str!("../../../../../src/runs/durable_suspend.rs")),
    ));
    others.push((
        "batches/adopted.rs".into(),
        production(include_str!("../../../../../src/runs/batches/adopted.rs")),
    ));
    for (name, other) in others {
        for update in other.split("UPDATE run_batch_detached SET ").skip(1) {
            let assignments = update.split(" WHERE ").next().unwrap();
            assert!(
                !assignments
                    .split(',')
                    .any(|assignment| { assignment.split('=').next().unwrap().trim() == "state" }),
                "{name} writes a detached row's state outside `finish`"
            );
        }
    }
}
