use crate::common;

use std::sync::{Arc, Mutex};

use cairn_core::internal::execution::jobs::{continue_job_impl, in_flight_launch_for_test};
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;

async fn seed_job(db: &LocalDb, head_turn_state: &str) {
    let project_id = common::create_project(db, "race").await;
    let head_turn_state = head_turn_state.to_string();
    db.write(|conn| {
        let project_id = project_id.clone();
        let head_turn_state = head_turn_state.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                 VALUES ('issue-1', ?1, 42, 'test issue', 'active', 1, 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES ('exec-1', 'recipe-default', 'issue-1', ?1, 'running', 1, 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, uri_segment,
                                   status, created_at, updated_at)
                 VALUES ('job-1', 'exec-1', 'issue-1', ?1, 'Builder', 'builder', 'running', 1, 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO sessions (id, job_id, status, backend_id, created_at, updated_at)
                 VALUES ('session-1', 'job-1', 'open', 'handle-1', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO runs (id, issue_id, project_id, job_id, status, session_id,
                                   created_at, updated_at, start_mode)
                 VALUES ('run-1', 'issue-1', ?1, 'job-1', 'live', 'session-1', 1, 1, 'resume')",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason,
                                    created_at, updated_at)
                 VALUES ('turn-1', 'session-1', 'run-1', 'job-1', 1, ?1, 'initial', 1, 1)",
                params![head_turn_state.as_str()],
            )
            .await?;
            conn.execute(
                "UPDATE jobs SET current_session_id = 'session-1', current_turn_id = 'turn-1'
                 WHERE id = 'job-1'",
                (),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

fn delivered_wakes(stdin: &Arc<Mutex<Vec<u8>>>) -> usize {
    let bytes = stdin.lock().unwrap().clone();
    String::from_utf8_lossy(&bytes)
        .lines()
        .filter(|line| !line.trim().is_empty())
        .count()
}

async fn seed_cold_start(db: &LocalDb) {
    seed_job(db, "pending").await;
    db.write(|conn| {
        Box::pin(async move {
            conn.execute(
                "UPDATE runs SET status = 'starting', start_mode = 'fresh' WHERE id = 'run-1'",
                (),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

async fn run_count(db: &LocalDb) -> i64 {
    common::scalar_i64_by_id(db, "SELECT COUNT(*) FROM runs WHERE job_id = ?1", "job-1").await
}

async fn turn_count(db: &LocalDb) -> i64 {
    common::scalar_i64_by_id(db, "SELECT COUNT(*) FROM turns WHERE job_id = ?1", "job-1").await
}

async fn resume_event_count(db: &LocalDb) -> i64 {
    common::scalar_i64_by_id(
        db,
        "SELECT COUNT(*) FROM events WHERE run_id = ?1 AND event_type = 'user:continuation'",
        "run-1",
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_concurrent_resumes_mint_one_agent_context() {
    let (_temp, orch) = common::test_orchestrator().await;
    seed_job(&orch.db.local, "complete").await;
    let delivered = common::register_recording_process(&orch, "run-1", "session-1");

    let first = orch.clone();
    let second = orch.clone();
    let first = std::thread::spawn(move || {
        continue_job_impl(
            cairn_core::models::WakeCause::Addressed,
            &first,
            "job-1",
            None,
            None,
            None,
        )
    });
    let second = std::thread::spawn(move || {
        continue_job_impl(
            cairn_core::models::WakeCause::Addressed,
            &second,
            "job-1",
            None,
            None,
            None,
        )
    });
    let outcomes: Vec<Result<String, String>> = [first.join().unwrap(), second.join().unwrap()]
        .into_iter()
        .map(|result| result.map(|run| run.id))
        .collect();

    assert_eq!(
        delivered_wakes(&delivered),
        1,
        "one wake must wake the agent exactly once: {outcomes:?}"
    );
    assert_eq!(
        outcomes,
        vec![Ok("run-1".to_string()), Ok("run-1".to_string())],
        "both callers must end up on the one in-flight run — the loser attaches to it rather than \
         launching its own or being refused"
    );
    assert_eq!(
        resume_event_count(&orch.db.local).await,
        1,
        "one resume prompt is stored, not one per routed wake fact"
    );
    assert_eq!(
        turn_count(&orch.db.local).await,
        2,
        "the settled head turn plus exactly one successor for this wake"
    );
}

#[tokio::test]
async fn a_running_turn_on_a_serving_process_is_in_flight() {
    let (_temp, orch) = common::test_orchestrator().await;
    seed_job(&orch.db.local, "running").await;
    let _delivered = common::register_recording_process(&orch, "run-1", "session-1");
    orch.process_state.begin_turn("run-1", "turn-1");

    assert_eq!(
        in_flight_launch_for_test(&orch, "job-1").unwrap(),
        Some("run-1".to_string())
    );
}

#[tokio::test]
async fn a_running_turn_with_no_live_process_is_not_in_flight() {
    let (_temp, orch) = common::test_orchestrator().await;
    seed_job(&orch.db.local, "running").await;

    assert_eq!(in_flight_launch_for_test(&orch, "job-1").unwrap(), None);
}

#[tokio::test]
async fn a_pending_head_turn_is_not_in_flight() {
    let (_temp, orch) = common::test_orchestrator().await;
    seed_job(&orch.db.local, "pending").await;
    let _delivered = common::register_recording_process(&orch, "run-1", "session-1");
    orch.process_state.begin_turn("run-1", "turn-1");

    assert_eq!(in_flight_launch_for_test(&orch, "job-1").unwrap(), None);
}

#[tokio::test]
async fn a_cold_start_is_in_flight_until_its_process_registers() {
    let (_temp, orch) = common::test_orchestrator().await;
    seed_cold_start(&orch.db.local).await;

    assert_eq!(
        in_flight_launch_for_test(&orch, "job-1").unwrap(),
        None,
        "nothing durable distinguishes this state from an idle job"
    );

    let claim = orch.claim_job_launch("job-1", "run-1");
    assert_eq!(
        in_flight_launch_for_test(&orch, "job-1").unwrap(),
        Some("run-1".to_string()),
        "an admitted cold start owns this job's launch until its process registers"
    );

    drop(claim);
    assert_eq!(in_flight_launch_for_test(&orch, "job-1").unwrap(), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_racing_a_cold_start_attaches_instead_of_launching() {
    let (_temp, orch) = common::test_orchestrator().await;
    seed_cold_start(&orch.db.local).await;
    let _claim = orch.claim_job_launch("job-1", "run-1");

    let resuming = orch.clone();
    let outcome = std::thread::spawn(move || {
        continue_job_impl(
            cairn_core::models::WakeCause::Addressed,
            &resuming,
            "job-1",
            None,
            None,
            None,
        )
    })
    .join()
    .unwrap()
    .map(|run| run.id);

    assert_eq!(
        outcome,
        Ok("run-1".to_string()),
        "the resume must attach to the cold start's run"
    );
    assert_eq!(
        run_count(&orch.db.local).await,
        1,
        "no second run may be minted for the cold start's session"
    );
    assert_eq!(
        turn_count(&orch.db.local).await,
        1,
        "the cold start's initial turn is the only turn"
    );
}
