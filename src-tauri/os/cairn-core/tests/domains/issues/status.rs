use cairn_core::internal::orchestrator::lifecycle::resolution_kill_gate;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::issues::crud;
use cairn_core::issues::resolution_tests::{self as fixture, OnTerm};
use cairn_core::issues::status::testing::{settle_live_work_before_row, stop_live_work};
use cairn_core::issues::status::{
    live_work_for_issue, orch_with_queued_job, resolve_terminal, update_status, ResolutionActor,
    ResolutionRefusal, SettlementReport, StopFailure,
};
use cairn_core::transitions::Resolution;
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;
use std::time::Duration;

#[tokio::test]
async fn a_stop_failure_leaves_the_issue_unresolved() {
    let orch = orch_with_queued_job().await;
    crate::common::unit_test_defaults(&orch);
    let live_work = live_work_for_issue(&orch, "issue-1").await.unwrap();
    assert_eq!(live_work.len(), 1);
    orch.db
        .local
        .execute("DELETE FROM jobs WHERE id = 'job-queued'", ())
        .await
        .unwrap();

    let refusal = stop_live_work(&orch, "issue-1", &live_work, Resolution::Closed)
        .await
        .expect_err("a vanished job cannot be confirmed stopped");
    assert!(matches!(refusal, ResolutionRefusal::Rejected(_)));

    let status = orch
        .db
        .local
        .query_opt_text(
            "SELECT status FROM issues WHERE id = ?1",
            params!["issue-1"],
        )
        .await
        .unwrap();
    assert_eq!(
        status.as_deref(),
        Some("active"),
        "the issue stays open when its work could not be stopped"
    );
}

fn resolve_in_background(
    orch: &Orchestrator,
    resolution: Resolution,
) -> tokio::task::JoinHandle<Result<SettlementReport, String>> {
    let resolver = orch.clone();
    cairn_common::task::spawn(async move {
        let db = resolver.db.local.clone();
        resolve_terminal(&resolver, &db, "issue-1", resolution, StopFailure::Refuses)
            .await
            .map_err(|refusal| refusal.to_string())
    })
}

async fn issue_status(orch: &Orchestrator) -> Option<String> {
    orch.db
        .local
        .query_opt_text("SELECT status FROM issues WHERE id = 'issue-1'", ())
        .await
        .unwrap()
}

async fn running_job(job: &str) -> fixture::FanOut {
    let sql = format!(
        "{}\n{}\n
         INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, started_at, updated_at)
          VALUES('t-{job}', 's-{job}', 'r-{job}', '{job}', 1, 'running', 'initial', 1, 1, 1);
         UPDATE jobs SET current_turn_id = 't-{job}', current_session_id = 's-{job}' WHERE id = '{job}';",
        fixture::BASE_SQL,
        fixture::job_sql(job, None, "running", 1),
    );
    let orch = fixture::orchestrator_over(&format!("{job}.db"), &sql).await;
    let run = format!("r-{job}");
    let pid = fixture::register(
        &orch,
        &run,
        &format!("s-{job}"),
        job,
        Some(&format!("t-{job}")),
        OnTerm::Exit,
    );
    fixture::FanOut::new(orch, vec![run], vec![pid])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resolution_of_150_finished_jobs_records_its_row_before_any_teardown() {
    let fan_out = fixture::finished_fan_out("row-first", 150, OnTerm::Exit).await;
    let orch = fan_out.orch.clone();
    crate::common::unit_test_defaults(&orch);
    let gate = resolution_kill_gate::hold(fan_out.runs.clone());
    let resolving = resolve_in_background(&orch, Resolution::Done);
    assert!(
        fixture::wait_for_issue_status(&orch, "done", Duration::from_secs(5)).await,
        "the row records within 5 s while every process's end is held"
    );
    assert_eq!(fan_out.registered(), 151, "no process ended before the row");
    gate.release();
    let report = resolving.await.unwrap().unwrap();
    assert!(!report.has_pending(), "{report}");
    assert_eq!(fan_out.registered(), 0, "every process ended after the row");
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT COUNT(*) FROM sessions WHERE status = 'open'",
                (),
                |row| row.i64(0)
            )
            .await
            .unwrap(),
        Some(0)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_job_is_stopped_before_the_row() {
    let fan_out = running_job("running-before-row").await;
    let orch = fan_out.orch.clone();
    crate::common::unit_test_defaults(&orch);
    let gate = resolution_kill_gate::hold(fan_out.runs.clone());
    let resolving = resolve_in_background(&orch, Resolution::Closed);
    assert!(gate.wait_reached(1, Duration::from_secs(30)));
    assert_eq!(
        issue_status(&orch).await.as_deref(),
        Some("active"),
        "nothing records while a running job's process is still ending"
    );
    gate.release();
    resolving.await.unwrap().unwrap();
    assert_eq!(fan_out.registered(), 0);
    assert_eq!(issue_status(&orch).await.as_deref(), Some("closed"));
    assert_eq!(
        orch.db
            .local
            .query_opt_text(
                "SELECT state FROM turns WHERE id = 't-running-before-row'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
        Some("cancelled")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_in_flight_stop_failure_leaves_the_issue_unresolved_and_a_retry_resolves_it() {
    let fan_out = running_job("running-stop-fails").await;
    let orch = fan_out.orch.clone();
    crate::common::unit_test_defaults(&orch);
    let gate = resolution_kill_gate::hold(fan_out.runs.clone());
    gate.fail("process exit not confirmed");
    resolve_in_background(&orch, Resolution::Closed)
        .await
        .unwrap()
        .expect_err("a process that may still write refuses the resolution");
    assert_eq!(issue_status(&orch).await.as_deref(), Some("active"));
    let db = &orch.db.local;
    assert_eq!(
        db.query_opt_text(
            "SELECT status FROM jobs WHERE id = 'running-stop-fails'",
            ()
        )
        .await
        .unwrap()
        .as_deref(),
        Some("cancelled")
    );
    assert_eq!(
        db.query_opt_text(
            "SELECT status FROM sessions WHERE id = 's-running-stop-fails'",
            ()
        )
        .await
        .unwrap()
        .as_deref(),
        Some("closed")
    );
    assert_eq!(fan_out.registered(), 1, "the process is still registered");

    let retry = resolution_kill_gate::hold(fan_out.runs.clone());
    retry.release();
    resolve_in_background(&orch, Resolution::Closed)
        .await
        .unwrap()
        .expect("the retry ends the process and records the resolution");
    assert_eq!(issue_status(&orch).await.as_deref(), Some("closed"));
    assert_eq!(fan_out.registered(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn work_admitted_after_the_census_is_ended_before_the_row() {
    let sql = format!(
        "{}\n{}\n{}\n
         UPDATE runs SET status = 'starting' WHERE id = 'r-late-launch';",
        fixture::BASE_SQL,
        fixture::job_sql("late-delivery", None, "complete", 1),
        fixture::job_sql("late-launch", None, "pending", 2),
    );
    let orch = fixture::orchestrator_over("late-work.db", &sql).await;
    crate::common::unit_test_defaults(&orch);
    let pid = fixture::register(
        &orch,
        "r-late-delivery",
        "s-late-delivery",
        "late-delivery",
        None,
        OnTerm::Exit,
    );
    let runs = vec!["r-late-delivery".to_string(), "r-late-launch".to_string()];
    let _fan_out = fixture::FanOut::new(orch.clone(), runs.clone(), vec![pid]);
    orch.db
        .local
        .execute(
            "UPDATE runs SET status = 'live' WHERE id = 'r-late-launch'",
            (),
        )
        .await
        .unwrap();
    let census = live_work_for_issue(&orch, "issue-1").await.unwrap();
    assert_eq!(census.len(), 2, "{census:?}");
    orch.db
        .local
        .execute_script(
            "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
              VALUES('t-late', 's-late-delivery', 'r-late-delivery', 'late-delivery', 2, 'pending', 'follow_up', 3, 3);
             UPDATE runs SET status = 'starting' WHERE id = 'r-late-launch';",
        )
        .await
        .unwrap();
    let gate = resolution_kill_gate::hold(runs);
    gate.fail("held for the test");
    let (pending, teardown, in_flight_jobs) = settle_live_work_before_row(
        &orch,
        &orch.db.local,
        "issue-1",
        "cairn://p/proj/1",
        &census,
        Resolution::Done,
        None,
    )
    .await;
    assert!(teardown.is_empty(), "{:?}", teardown);
    assert_eq!(pending.len(), 2, "{:?}", pending);
    assert_eq!(in_flight_jobs, 2, "the event counts what the row waited on");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_direct_resolution_times_its_latency_from_the_call() {
    let orch = orch_with_queued_job().await;
    crate::common::unit_test_defaults(&orch);
    let db = orch.db.local.clone();
    let held = crud::lock_resolution(&db, "issue-1").await;
    let called_at = chrono::Utc::now().timestamp_millis();
    let resolver = orch.clone();
    let resolving = cairn_common::task::spawn(async move {
        update_status(&resolver, "issue-1", "closed", ResolutionActor::User).await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(held);
    resolving.await.unwrap().unwrap();
    let settled = fixture::settled_event(&orch, "issue-1", Duration::from_secs(5))
        .await
        .expect("the settlement records its event");
    let requested = settled["requested_at_ms"].as_i64().unwrap();
    let row = settled["row_recorded_at_ms"].as_i64().unwrap();
    assert!(
        requested >= called_at && requested < called_at + 300,
        "{settled}"
    );
    assert!(row - requested >= 300, "the guard wait counts: {settled}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reopen_waits_for_the_post_row_teardown() {
    let fan_out = fixture::finished_fan_out("reopen-waits", 1, OnTerm::Exit).await;
    let orch = fan_out.orch.clone();
    crate::common::unit_test_defaults(&orch);
    let gate = resolution_kill_gate::hold(fan_out.runs.clone());
    let resolving = resolve_in_background(&orch, Resolution::Done);
    assert!(fixture::wait_for_issue_status(&orch, "done", Duration::from_secs(30)).await);
    assert!(gate.wait_reached(1, Duration::from_secs(30)));
    let db = orch.db.local.clone();
    let reopen = crud::unresolve(&db, &*orch.services.clock, "issue-1");
    tokio::pin!(reopen);
    std::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(reopen.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    gate.release();
    resolving.await.unwrap().unwrap();
    assert_eq!(fan_out.registered(), 0);
    reopen.await.unwrap();
    assert_ne!(issue_status(&orch).await.as_deref(), Some("done"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_teardown_after_the_row_is_left_to_resolution_cleanups() {
    let fan_out = fixture::finished_fan_out("cleanup-left", 1, OnTerm::Exit).await;
    let orch = fan_out.orch.clone();
    crate::common::unit_test_defaults(&orch);
    let gate = resolution_kill_gate::hold(fan_out.runs.clone());
    gate.fail("process exit not confirmed");
    let report = resolve_in_background(&orch, Resolution::Done)
        .await
        .unwrap()
        .expect("a finished job's failed teardown does not refuse");
    assert!(report.has_pending(), "{report}");
    assert_eq!(issue_status(&orch).await.as_deref(), Some("done"));
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT COUNT(*) FROM resolution_cleanups WHERE kind = 'issue' AND subject_id = 'issue-1'",
                (),
                |row| row.i64(0)
            )
            .await
            .unwrap(),
        Some(1)
    );
}
