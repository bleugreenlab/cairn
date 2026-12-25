use cairn_core::execution::advancement::recompute_job;
use cairn_core::execution::advancement::warm_provider_run_testing::*;
use cairn_core::models::JobStatus;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_workflow::advancement::recompute::recompute_job_status_conn;

async fn derived(db: &LocalDb, job: &str) -> JobStatus {
    let job = job.to_string();
    db.read(move |conn| {
        let job = job.clone();
        Box::pin(async move { recompute_job_status_conn(conn, &job).await })
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn warm_run_does_not_hold_a_confirmed_plan_handoff_open() {
    let temp = tempfile::tempdir().unwrap();
    let fx = fixture();
    let db = test_db(temp.path()).await;
    seed(&db, &fx).await;
    add_turn(
        &db,
        "j-planner",
        "t-plan",
        "complete",
        Some("artifact_handoff"),
        2,
    )
    .await;
    add_artifact(&db, "j-planner", "a-plan", "plan", 1).await;
    add_run(&db, "j-planner", "r-planner", "live").await;
    cairn_core::execution::queue::testing::seed_stored_status(&db).await;

    let (orch, _effects) = orchestrator(db, temp.path());
    cairn_core::execution::queue::testing::admit(&orch, "j-planner").await;
    let spares = |step: &'static str| {
        cairn_core::execution::queue::testing::assert_a_claim_spares(&orch, "e-1", step)
    };
    spares("before the confirmed plan completes its planner").await;
    recompute_job(&orch, "j-planner").unwrap();
    spares("after the planner completes, before the builder is dispatched").await;

    let planner_status = orch
        .db
        .local
        .query_one(
            "SELECT status FROM jobs WHERE id = 'j-planner'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(planner_status, "complete");

    let claimed = cairn_workflow::advancement::advance_execution_impl(
        &cairn_core::internal::workflow_host::runtime(&orch),
        "e-1",
    )
    .unwrap();
    assert_eq!(
        claimed
            .iter()
            .map(|job| job.id.as_str())
            .collect::<Vec<_>>(),
        vec!["j-builder"],
        "a completed planner dispatches the builder"
    );
    spares("once the builder is dispatched").await;

    let (run_status, run_session) = orch
        .db
        .local
        .query_one(
            "SELECT status, session_id FROM runs WHERE id = 'r-planner'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        (run_status.as_str(), run_session.as_str()),
        ("live", "s-planner"),
        "the warm run keeps its live status and its session"
    );
    let (session_status, session_backend) = orch
        .db
        .local
        .query_one(
            "SELECT status, backend FROM sessions WHERE id = 's-planner'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        (session_status.as_str(), session_backend.as_str()),
        ("open", "codex"),
        "the Codex session stays open with its backend id intact"
    );
}

#[tokio::test]
async fn genuinely_running_turn_with_active_run_stays_running() {
    let temp = tempfile::tempdir().unwrap();
    let fx = fixture();
    let db = test_db(temp.path()).await;
    seed(&db, &fx).await;
    add_turn(&db, "j-planner", "t-plan", "running", None, 2).await;
    add_run(&db, "j-planner", "r-planner", "live").await;
    assert_eq!(derived(&db, "j-planner").await, JobStatus::Running);

    set_job_status(&db, "j-builder", "running").await;
    add_turn(&db, "j-builder", "t-build", "pending", None, 3).await;
    add_run(&db, "j-builder", "r-builder", "starting").await;
    assert_eq!(derived(&db, "j-builder").await, JobStatus::Running);
}

#[tokio::test]
async fn start_and_resume_gaps_with_an_active_run_stay_running() {
    let temp = tempfile::tempdir().unwrap();
    let fx = fixture();
    let db = test_db(temp.path()).await;
    seed(&db, &fx).await;
    add_run(&db, "j-planner", "r-planner", "starting").await;
    assert_eq!(
        derived(&db, "j-planner").await,
        JobStatus::Running,
        "a start gap has no turn row yet; the admitted run is the liveness"
    );

    set_job_status(&db, "j-builder", "running").await;
    add_turn(&db, "j-builder", "t-build", "interrupted", None, 3).await;
    add_run(&db, "j-builder", "r-builder", "starting").await;
    assert_eq!(
        derived(&db, "j-builder").await,
        JobStatus::Running,
        "an interrupted turn is a pause, not an outcome: the resume run is live"
    );
}
