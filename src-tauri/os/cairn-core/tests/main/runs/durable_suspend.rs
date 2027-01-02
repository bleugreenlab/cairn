use cairn_core::internal::backends::codex::ScriptedStdinFixture;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::runs::batches::types::TerminalWaitEvent;
use cairn_core::runs::batches::{adopted, detached};
use cairn_core::runs::durable_suspend::{testing::*, *};
use cairn_core::runs::{mcp_continuation, owned_wait};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_fleet::handle::{DispatchFleetExt as _, TestingFleetExt as _};
use std::{collections::HashSet, sync::Arc, time::Duration};

use cairn_config::mcp_tools::McpToolCatalog;
use cairn_core::execution::jobs::{continue_job_impl, ResumeContext};
use cairn_core::internal::gateway::{
    McpCallOutcome, McpGateway, McpResourceDef, McpTaskOutcome, McpToolCallResult,
};
use cairn_core_base::services::testing::CapturingEmitter;

use async_trait::async_trait;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
fn turn_changes(emitter: &CapturingEmitter) -> Vec<serde_json::Value> {
    emitter
        .events_named("db-change")
        .into_iter()
        .filter(|payload| payload.get("table").and_then(|t| t.as_str()) == Some("turns"))
        .collect()
}
#[test]
fn only_commit_authority_holds_a_tree_batchs_branch() {
    for commits in [false, true] {
        for host in [false, true] {
            for verdict_only in [false, true] {
                let condition: Condition = serde_json::from_value(serde_json::json!({
                    "kind": "run_batch",
                    "request_id": "capability-table",
                    "commits": commits,
                    "host": host,
                    "verdict_only": verdict_only,
                }))
                .unwrap();
                assert_eq!(
                    condition.holds_branch(),
                    commits && !host,
                    "commits={commits}, host={host}, verdict_only={verdict_only}"
                );
            }
        }
    }
    let legacy: Condition =
        serde_json::from_str(r#"{"kind":"run_batch","request_id":"legacy-commit","commits":true}"#)
            .unwrap();
    assert!(legacy.holds_branch(), "legacy committing rows fail closed");
}
fn ownership_test_run_batch_record(mut record: Record) -> Record {
    record.condition = Condition::RunBatch {
        request_id: "request".to_string(),
        commits: false,
        label: None,
        host: false,
        identity: None,
        verdict_only: false,
        settlement: None,
        bound: None,
    };
    record
}
async fn seed_pending_permission(db: &LocalDb, record: &Record) {
    let record = record.clone();
    db.write(|conn| {
            let record = record.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO permission_requests(id,run_id,job_id,tool_use_id,tool_name,tool_input,status,created_at,turn_id) VALUES(?1,?2,?3,?4,'run','{}','pending',?5,?6)",
                    params![
                        format!("permission-{}", record.id),
                        record.run_id,
                        record.job_id,
                        record.tool_use_id,
                        chrono::Utc::now().timestamp() as i32,
                        record.turn_id,
                    ],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}
async fn active_wait_count_for_call(db: &LocalDb, record: &Record) -> i64 {
    let (run_id, tool_use_id) = (record.run_id.clone(), record.tool_use_id.clone());
    db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT COUNT(*) FROM agent_waits WHERE run_id=?1 AND tool_use_id=?2 AND state IN ('pending','resolving')",
                        params![run_id, tool_use_id],
                    )
                    .await?;
                rows.next().await?.unwrap().i64(0)
            })
        })
        .await
        .unwrap()
}
#[tokio::test]
async fn run_batch_handoff_is_not_published_without_a_confirmed_goal_pause() {
    let (orch, record, _) = durable_env().await;
    let record = run_batch_record(&record, false);
    let (stdin, requests, _) =
        cairn_core::internal::backends::codex::scripted_owned_goal_stdin_for_test(
            "native-thread",
            "provider-predecessor",
            vec![
                owned_goal_reply("active"),
                Ok(serde_json::Value::Null),
                owned_goal_reply("active"),
                owned_goal_reply("active"),
                owned_goal_reply("active"),
            ],
        );
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::new(
        Arc::new(std::sync::Mutex::new(None)),
        Arc::new(std::sync::Mutex::new(Some(stdin))),
        Some("session-1".to_string()),
        Some("job-1".to_string()),
    );
    handle.backend = Some("codex".to_string());
    handle.begin_turn("pred-turn");
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-1".to_string(), handle);

    match suspend(&orch, &orch.db.local, &record).await {
        Ok(_) => panic!("an unconfirmed provider pause must fail closed"),
        Err(error) => error,
    };
    assert_eq!(active_wait_count_for_call(&orch.db.local, &record).await, 0);
    assert_eq!(turn_state_of(&orch, "pred-turn").await, "running");
    let sent = requests.lock().unwrap();
    assert_eq!(sent.len(), 5);
    assert_eq!(sent[0]["method"], "thread/goal/get");
    assert_eq!(sent[1]["method"], "thread/goal/set");
    assert_eq!(sent[2]["method"], "thread/goal/get");
    assert_eq!(sent[3]["method"], "thread/goal/get");
    assert_eq!(sent[4]["method"], "thread/goal/set");
    assert_eq!(sent[4]["params"]["status"], "active");
    assert!(sent
        .iter()
        .all(|request| request["method"] != "turn/interrupt"));
}
#[tokio::test]
async fn durable_wait_without_a_provider_process_still_establishes_the_park() {
    let (orch, record, _) = durable_env().await;
    let record = run_batch_record(&record, false);

    let _handoff = suspend(&orch, &orch.db.local, &record)
        .await
        .expect("a missing provider process has no native continuation to fence");

    assert_eq!(wait_state(&orch).await, "pending");
    assert_eq!(turn_state_of(&orch, "pred-turn").await, "yielded");
}
#[tokio::test]
async fn durable_wait_without_provider_stdin_still_establishes_the_park() {
    let (orch, record, _) = durable_env().await;
    let record = run_batch_record(&record, false);
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::new(
        Arc::new(std::sync::Mutex::new(None)),
        Arc::new(std::sync::Mutex::new(None)),
        Some("session-1".to_string()),
        Some("job-1".to_string()),
    );
    handle.backend = Some("codex".to_string());
    handle.begin_turn("pred-turn");
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-1".to_string(), handle);

    let _handoff = suspend(&orch, &orch.db.local, &record)
        .await
        .expect("a process without stdin has no native continuation to fence");

    assert_eq!(wait_state(&orch).await, "pending");
    assert_eq!(turn_state_of(&orch, "pred-turn").await, "yielded");
}
#[tokio::test]
async fn permission_first_refuses_a_second_outer_run_batch_owner() {
    let (orch, record, _) = durable_env().await;
    let record = ownership_test_run_batch_record(record);
    seed_pending_permission(&orch.db.local, &record).await;

    assert!(insert(&orch.db.local, &record).await.is_err());
    assert_eq!(active_wait_count_for_call(&orch.db.local, &record).await, 0);
}
#[tokio::test]
async fn permission_owner_rejects_run_batch_before_native_goal_pause() {
    let (orch, record, _) = durable_env().await;
    let record = ownership_test_run_batch_record(record);
    seed_pending_permission(&orch.db.local, &record).await;
    let (stdin, requests, _) =
        scripted_durable_wait_stdin_for_test("native-thread", "provider-predecessor");
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::new(
        Arc::new(std::sync::Mutex::new(None)),
        Arc::new(std::sync::Mutex::new(Some(stdin))),
        Some("session-1".to_string()),
        Some("job-1".to_string()),
    );
    handle.backend = Some("codex".to_string());
    handle.begin_turn("pred-turn");
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-1".to_string(), handle);

    assert!(suspend(&orch, &orch.db.local, &record).await.is_err());
    assert_eq!(active_wait_count_for_call(&orch.db.local, &record).await, 0);
    assert_eq!(turn_state_of(&orch, "pred-turn").await, "running");
    assert!(
        requests.lock().unwrap().is_empty(),
        "permission ownership must be decided before the native goal is read or changed"
    );
}
#[tokio::test]
async fn failed_insert_restores_the_native_goals_prior_status() {
    let (orch, record, _) = durable_env().await;
    let record = run_batch_record(&record, false);
    let condition = serde_json::to_string(&Condition::Duration).unwrap();
    orch.db
            .local
            .execute(
                "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at) VALUES(?1,?2,?3,?4,?5,'different-tool',?6,'resolved',?7)",
                params![
                    record.id.as_str(),
                    record.job_id.as_str(),
                    record.run_id.as_str(),
                    record.session_id.as_str(),
                    record.turn_id.as_str(),
                    condition,
                    record.created,
                ],
            )
            .await
            .unwrap();
    let (stdin, requests, _) =
        scripted_durable_wait_rollback_stdin_for_test("native-thread", "provider-predecessor");
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::new(
        Arc::new(std::sync::Mutex::new(None)),
        Arc::new(std::sync::Mutex::new(Some(stdin))),
        Some("session-1".to_string()),
        Some("job-1".to_string()),
    );
    handle.backend = Some("codex".to_string());
    handle.begin_turn("pred-turn");
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-1".to_string(), handle);

    assert!(suspend(&orch, &orch.db.local, &record).await.is_err());
    assert_eq!(turn_state_of(&orch, "pred-turn").await, "running");
    let sent = requests.lock().unwrap();
    assert_eq!(sent.len(), 4);
    assert_eq!(sent[0]["method"], "thread/goal/get");
    assert_eq!(sent[1]["params"]["status"], "paused");
    assert_eq!(sent[2]["method"], "thread/goal/get");
    assert_eq!(sent[3]["params"]["status"], "active");
}
#[derive(Debug, PartialEq)]
struct OwnershipSnapshot {
    state: String,
    resolution: Option<String>,
    resolved_at: Option<i64>,
    successor_turn_id: Option<String>,
    result_stored_at: Option<i64>,
}
async fn ownership_snapshot(db: &LocalDb, id: &str) -> OwnershipSnapshot {
    let id = id.to_string();
    db.query_one(
        "SELECT state,resolution_json,resolved_at,successor_turn_id,result_stored_at \
             FROM agent_waits WHERE id=?1",
        params![id],
        |row| {
            Ok(OwnershipSnapshot {
                state: row.text(0)?,
                resolution: row.opt_text(1)?,
                resolved_at: row.opt_i64(2)?,
                successor_turn_id: row.opt_text(3)?,
                result_stored_at: row.opt_i64(4)?,
            })
        },
    )
    .await
    .unwrap()
}
async fn relinquish(db: &LocalDb, record: &Record) -> DbResult<RelinquishOutcome> {
    let (run_id, tool_use_id) = (record.run_id.clone(), record.tool_use_id.clone());
    db.write(|conn| {
        let (run_id, tool_use_id) = (run_id.clone(), tool_use_id.clone());
        Box::pin(async move { relinquish_to_inner_wait(conn, &run_id, &tool_use_id).await })
    })
    .await
}
async fn queue_deferred_replay(orch: &Orchestrator) {
    let db = &orch.db.local;
    let repo = orch.config_dir.join("repo");
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
    std::fs::create_dir_all(&store).unwrap();
    db.execute(
        "UPDATE projects SET repo_path=?1 WHERE id='p'",
        (repo.to_string_lossy().into_owned(),),
    )
    .await
    .unwrap();
    db.execute("UPDATE jobs SET branch='agent/held' WHERE id='job-1'", ())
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
}
async fn deferred_replays(db: &LocalDb) -> usize {
    cairn_core::internal::orchestrator::conflict_session::list_pending_replay_requests(db)
        .await
        .unwrap()
        .len()
}
async fn await_deferred_replay_served(db: &LocalDb, exit: &str) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while deferred_replays(db).await > 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{exit} never served the replay deferred behind the batch"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}
#[tokio::test(flavor = "multi_thread")]
async fn a_held_batchs_answer_serves_the_replay_deferred_behind_it() {
    for transferred in [false, true] {
        let (orch, base, _) = durable_env().await;
        let db = &orch.db.local;
        queue_deferred_replay(&orch).await;
        let held = run_batch_record(&base, true);
        assert!(held.condition.holds_branch());
        insert_as(db, &held, Establish::Hold).await.unwrap();
        let expected = if transferred {
            assert_eq!(
                relinquish(db, &held).await.unwrap(),
                RelinquishOutcome::Transferred
            );
            HeldDelivery::Gone
        } else {
            HeldDelivery::Delivered
        };

        assert_eq!(
            deliver_held_inline(&orch, db, &held).await.unwrap(),
            expected
        );
        await_deferred_replay_served(db, &format!("the answer (transferred: {transferred})")).await;
    }
}
#[derive(Clone, Copy, Debug)]
enum AbandonmentExit {
    StartupRedrive,
}
async fn finishing_an_abandonment_serves_the_deferred_replay(exit: AbandonmentExit) {
    let (orch, base, _) = durable_env().await;
    let db = &orch.db.local;
    queue_deferred_replay(&orch).await;
    let held = run_batch_record(&base, true);
    insert(db, &held).await.unwrap();
    let first = match exit {
        AbandonmentExit::StartupRedrive => AbandonCause::OperatorCompact,
    };
    assert!(mark_abandoned(db, &held.id, first).await.unwrap());
    assert!(
        cairn_core::internal::orchestrator::base_advance::inflight_run_batch_on_branch(
            db,
            "job-1",
            "agent/held",
        )
        .await
        .unwrap()
        .is_some(),
        "the running batch holds while abandonment is unfinished"
    );
    db.execute(
            "UPDATE run_batch_detached SET state='settled', settled_ms=1 WHERE request_id='request-1' AND state='running'",
            (),
        )
        .await
        .unwrap();
    let holder = || async {
        cairn_core::internal::orchestrator::base_advance::inflight_run_batch_on_branch(
            db,
            "job-1",
            "agent/held",
        )
        .await
        .unwrap()
    };
    assert!(
        holder().await.is_none(),
        "the canonical settled batch suppresses its stale abandoned wait"
    );
    assert_eq!(deferred_replays(db).await, 1);

    match exit {
        AbandonmentExit::StartupRedrive => reconcile(&orch).await,
    }

    await_deferred_replay_served(db, &format!("{exit:?}")).await;
    assert_eq!(ownership_snapshot(db, &held.id).await.state, "cancelled");
    assert!(
        holder().await.is_none(),
        "nothing holds the branch once the abandonment is finished"
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn the_startup_redrive_of_an_abandonment_serves_the_deferred_replay() {
    finishing_an_abandonment_serves_the_deferred_replay(AbandonmentExit::StartupRedrive).await;
}
#[tokio::test]
async fn relinquish_resolves_one_pending_owner_once_without_result_or_successor() {
    let (orch, record, _) = durable_env().await;
    let record = ownership_test_run_batch_record(record);
    insert(&orch.db.local, &record).await.unwrap();

    assert_eq!(
        relinquish(&orch.db.local, &record).await.unwrap(),
        RelinquishOutcome::Transferred
    );
    let transferred = ownership_snapshot(&orch.db.local, &record.id).await;
    assert_eq!(transferred.state, "resolved");
    assert_eq!(
        transferred.resolution.as_deref(),
        Some(r#"{"outcome":"transferred_to_inner_wait"}"#)
    );
    assert!(transferred.resolved_at.is_some());
    assert!(transferred.successor_turn_id.is_none());
    assert!(transferred.result_stored_at.is_none());

    assert_eq!(
        relinquish(&orch.db.local, &record).await.unwrap(),
        RelinquishOutcome::AlreadyClaimed
    );
    assert_eq!(
        ownership_snapshot(&orch.db.local, &record.id).await,
        transferred,
        "an idempotent retry must not rewrite the resolution timestamp"
    );
}
#[tokio::test]
async fn relinquish_refuses_claimed_or_result_bearing_owners() {
    for (state, successor, result_stored_at) in [
        ("resolving", None, None),
        ("pending", Some("pred-turn"), None),
        ("pending", None, Some(123_i64)),
    ] {
        let (orch, mut record, _) = durable_env().await;
        record.id = format!(
            "wait-{state}-{}-{}",
            successor.is_some(),
            result_stored_at.is_some()
        );
        let record = ownership_test_run_batch_record(record);
        insert(&orch.db.local, &record).await.unwrap();
        orch.db
            .local
            .execute(
                "UPDATE agent_waits SET state=?2,successor_turn_id=?3,result_stored_at=?4 \
                     WHERE id=?1",
                params![record.id.as_str(), state, successor, result_stored_at],
            )
            .await
            .unwrap();
        let before = ownership_snapshot(&orch.db.local, &record.id).await;

        assert_eq!(
            relinquish(&orch.db.local, &record).await.unwrap(),
            RelinquishOutcome::AlreadyClaimed
        );
        assert_eq!(ownership_snapshot(&orch.db.local, &record.id).await, before);
    }
}
#[tokio::test]
async fn relinquish_reports_an_absent_outer_owner() {
    let (orch, record, _) = durable_env().await;
    assert_eq!(
        relinquish(&orch.db.local, &record).await.unwrap(),
        RelinquishOutcome::Absent
    );
}
#[tokio::test]
async fn relinquish_propagates_database_failure() {
    let root = tempfile::tempdir().unwrap();
    let db = LocalDb::open(root.path().join("unmigrated.db"))
        .await
        .unwrap();
    db.write(|conn| {
        Box::pin(async move { relinquish_to_inner_wait(conn, "missing-run", "missing-tool").await })
    })
    .await
    .unwrap_err();
}
fn sibling_record(base: &Record) -> Record {
    Record {
        id: "wait-2".into(),
        tool_use_id: "tool-2".into(),
        ..base.clone()
    }
}
#[tokio::test]
async fn a_pending_batch_wait_rearms_after_a_restart_and_resolves_on_settlement() {
    let (orch, base, _) = durable_env().await;
    register_warm(&orch);
    let batch = cairn_core::runs::batches::detached::DetachedBatch {
        job_id: "job-1".into(),
        run_id: "run-1".into(),
        ..cairn_core::runs::batches::detached::testing::running("req-r")
    };
    cairn_core::runs::batches::detached::insert(&orch.db.local, &batch)
        .await
        .unwrap();
    let record = Record {
        condition: Condition::Batch {
            uri: "cairn://p/prj/1/1/builder/batches/req-r".into(),
            request_id: "req-r".into(),
            job_id: "job-1".into(),
            project: "prj".into(),
        },
        deadline: None,
        ..base
    };
    insert(&orch.db.local, &record).await.unwrap();

    reconcile(&orch).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(wait_state(&orch).await, "pending");

    cairn_core::runs::batches::detached::settle_and_deliver(
        &orch,
        &orch.db.local,
        "req-r",
        cairn_core::runs::batches::detached::SUCCEEDED_VERDICT,
        "ok",
    )
    .await;
    for _ in 0..200 {
        if wait_state(&orch).await != "pending" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let resolution: Option<String> = orch
        .db
        .local
        .query_one(
            "SELECT resolution_json FROM agent_waits WHERE id='wait-1'",
            (),
            |row| row.opt_text(0),
        )
        .await
        .unwrap();
    let resolution = resolution.expect("the re-armed wait resolved");
    assert!(resolution.contains("settled: succeeded"), "{resolution}");
}
#[tokio::test]
async fn a_pending_remote_run_batch_stays_parked_through_a_restart() {
    let (orch, base, _) = durable_env().await;
    register_warm(&orch);
    let record = run_batch_record(&base, true);
    insert(&orch.db.local, &record).await.unwrap();

    reconcile(&orch).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert_eq!(wait_state(&orch).await, "pending");
    let detached: i64 = orch
        .db
        .local
        .query_one("SELECT COUNT(*) FROM run_batch_detached", (), |r| r.i64(0))
        .await
        .unwrap();
    assert_eq!(detached, 0, "nothing is released at boot");
    assert_eq!(tool_result_count(&orch).await, 0);
}
mod adoption {
    use super::*;
    use cairn_common::executor_protocol::ExecutorMessage;
    use cairn_core::runs::batches::{adopted, detached, PersistedSettlement, PlacedOn};
    use cairn_core::runs::durable_suspend::testing::{
        adopted_state, completed, is_ack, next_frame, park_record, resolution, result,
        with_settlement,
    };
    use tokio::sync::mpsc::UnboundedReceiver;

    fn no_ack_pending(frames: &mut UnboundedReceiver<ExecutorMessage>) -> bool {
        while let Ok(frame) = frames.try_recv() {
            if is_ack(&frame) {
                return false;
            }
        }
        true
    }

    #[tokio::test]
    async fn a_parked_batch_that_survives_a_restart_delivers_its_real_result_once() {
        let (orch, base, _) = durable_env().await;
        let record = run_batch_record(&base, false);
        cairn_core::runs::batches::ledger::testing::seed(
            &orch.db.local,
            "request-1",
            "tool-1",
            "job-1",
            "run-1",
            "p",
            1,
        )
        .await;
        park_record(&orch, &record).await;
        orch.db
            .local
            .write(|conn| {
                let record = record.clone();
                Box::pin(async move {
                    detached::insert_converted(
                        conn,
                        &record.id,
                        &record.job_id,
                        &record.run_id,
                        &record.condition,
                        detached::INLINE_CAPTURE,
                        record.created,
                    )
                    .await
                })
            })
            .await
            .unwrap();
        let mut frames = orch
            .fleet
            .attach_reported_machine_for_test("exec-a", &[("request-1", "attempt-1")]);
        adopted::start(&orch);

        let outcome = completed(&orch, "hello from exec-a", None);
        orch.fleet
            .handle_executor_message("exec-a", 1, result(outcome.clone()));
        let ExecutorMessage::ResultAck {
            request_id,
            attempt_id,
        } = next_frame(&mut frames, is_ack).await
        else {
            unreachable!()
        };
        assert_eq!(
            (request_id.as_str(), attempt_id.as_str()),
            ("request-1", "attempt-1")
        );
        assert!(
            matches!(
                adopted_state(&orch).await.as_deref(),
                Some("published" | "delivered")
            ),
            "acknowledged only once the settled outcome was recorded"
        );

        let resolution = resolution(&orch).await;
        assert!(resolution.contains("hello from exec-a"), "{resolution}");
        assert_eq!(tool_result_count(&orch).await, 1);
        assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
        for _ in 0..200 {
            if adopted_state(&orch).await.as_deref() == Some("delivered") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(adopted_state(&orch).await.as_deref(), Some("delivered"));
        cairn_core::runs::batches::open_requests::close_ended(&orch).await;
        assert_eq!(
            orch.db
                .local
                .query_text(
                    "SELECT \"end\" FROM run_batch_requests WHERE request_id='request-1' AND ended_ms IS NOT NULL",
                    (),
                )
                .await
                .unwrap()
                .as_deref(),
            Some("resumed"),
            "the runner that received it never ended its row"
        );
        assert_eq!(
            detached::load(&orch.db.local, "request-1")
                .await
                .unwrap()
                .unwrap()
                .state,
            detached::DetachedState::Settled,
        );
        assert_eq!(
            orch.db
                .local
                .query_one(
                    "SELECT COUNT(*) FROM suppressed_wakes WHERE source_kind='run_batch'",
                    (),
                    |row| row.i64(0),
                )
                .await
                .unwrap(),
            0,
            "the wait delivered the adopted result; its authority row owes no duplicate notice",
        );

        orch.fleet
            .handle_executor_message("exec-a", 1, result(outcome));
        assert!(is_ack(&next_frame(&mut frames, is_ack).await));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            tool_result_count(&orch).await,
            1,
            "the duplicate delivered nothing"
        );
        assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
    }

    #[tokio::test]
    async fn a_sweep_before_the_enrolled_list_loads_leaves_a_remote_batch_to_its_result() {
        let (orch, _base, _) = durable_env().await;
        let db = &orch.db.local;
        orch.fleet.expect_enrolled_remotes();
        detached::insert(
            db,
            &detached::DetachedBatch {
                job_id: "job-1".into(),
                run_id: "run-1".into(),
                lost_evidence: None,
                ..detached::testing::running("request-1")
            },
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO execution_queue(event_id,entry_id,sequence,runner_incarnation,request_id,attempt_id,project_id,state,executor_id,constraints_json,scoring_json,horizon_unix_ms,created_at) VALUES('event','entry',1,'runner-old','request-1','attempt-1','p','claimed','exec-a','{}','{}',0,1)",
            (),
        )
        .await
        .unwrap();
        assert_eq!(detached::sweep_unreported(&orch).await, 0);

        orch.fleet
            .declare_enrolled_remote("exec-a", "exec-a", "linux", "x86_64");
        orch.fleet.mark_enrolled_remotes_loaded();
        assert_eq!(detached::sweep_unreported(&orch).await, 0);

        let mut frames = orch
            .fleet
            .attach_reported_machine_for_test("exec-a", &[("request-1", "attempt-1")]);
        adopted::start(&orch);
        orch.fleet.handle_executor_message(
            "exec-a",
            1,
            result(completed(&orch, "hello from exec-a", None)),
        );
        assert!(is_ack(&next_frame(&mut frames, is_ack).await));
        for _ in 0..200 {
            if adopted_state(&orch).await.as_deref() == Some("delivered") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let row = detached::load(db, "request-1").await.unwrap().unwrap();
        assert_eq!(row.state, detached::DetachedState::Settled);
        assert!(row.output.unwrap().contains("hello from exec-a"));
        assert!(row.late_report.is_none());
    }

    #[tokio::test]
    async fn a_cancel_leaves_a_parked_batch_whose_result_was_adopted() {
        use cairn_core::runs::batches::{cancel, detached};
        let (orch, base, _) = durable_env().await;
        park_record(&orch, &run_batch_record(&base, false)).await;
        orch.db
                .local
                .execute(
                    "INSERT INTO run_batch_adopted_outcomes(request_id,attempt_id,job_id,executor_id,machine,outcome_json,state,received_ms) VALUES('request-1','attempt-1','job-1','exec-a','exec-a','{}','publishing',1)",
                    (),
                )
                .await
                .unwrap();

        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            "request-1",
            "operator",
            Duration::ZERO,
        )
        .await;
        assert_eq!(report, cancel::CancelReport::AlreadySettling);
        assert_eq!(wait_state(&orch).await, "pending");
        assert!(detached::load(&orch.db.local, "request-1")
            .await
            .unwrap()
            .is_none());
    }

    async fn late_notice(
        commits: bool,
        checkout: serde_json::Value,
        delta: Option<&str>,
    ) -> (String, String) {
        use cairn_core::runs::batches::cancel;
        let (orch, _base, _) = durable_env().await;
        let db = &orch.db.local;
        detached::insert(
            db,
            &detached::DetachedBatch {
                job_id: "job-1".into(),
                run_id: "run-1".into(),
                commits,
                lost_evidence: None,
                ..detached::testing::running("request-1")
            },
        )
        .await
        .unwrap();
        let report = cancel::cancel_batch(&orch, db, "request-1", "operator", Duration::ZERO).await;
        assert_eq!(report, cancel::CancelReport::SettledUnheld);

        let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        adopted::start(&orch);
        let mut outcome = completed(&orch, "late output", delta);
        let cairn_common::executor_protocol::CellOutcome::Completed { metadata, .. } = &mut outcome
        else {
            unreachable!()
        };
        metadata.checkout_settlement = serde_json::from_value(checkout).unwrap();
        orch.fleet
            .handle_executor_message("exec-a", 1, result(outcome));
        assert!(is_ack(&next_frame(&mut frames, is_ack).await));
        let notice = db
            .query_opt_text(
                "SELECT content FROM suppressed_wakes WHERE id='run-batch:request-1:late'",
                (),
            )
            .await
            .unwrap()
            .expect("the late result is announced");
        let row = detached::load(db, "request-1").await.unwrap().unwrap();
        let page = detached::late_notice_sentence(&row, row.late_report.as_ref().unwrap());
        (notice, page)
    }

    #[tokio::test]
    async fn a_late_result_names_the_commit_its_executor_could_not_save() {
        let (notice, page) = late_notice(
            true,
            serde_json::json!({
                "publicationFailure": "disk full. Commit abc keeps a copy on this machine only, at `refs/cairn/stranded/job/attempt-1`.",
                "excludedNestedRepositories": ["vendor/nested"]
            }),
            None,
        )
        .await;
        for text in [&notice, &page] {
            assert!(text.contains("disk full"), "{text}");
            assert!(text.contains("refs/cairn/stranded/job/attempt-1"), "{text}");
            assert!(text.contains("vendor/nested"), "{text}");
            assert!(
                !text.contains("because the batch had already been settled"),
                "{text}"
            );
        }
        assert!(notice.contains("cancelled by operator"), "{notice}");
        assert!(notice.contains("checkout settlement failed"), "{notice}");
        assert!(!notice.contains("its commit was discarded"), "{notice}");
    }

    #[tokio::test]
    async fn a_late_result_with_an_unclean_checkout_does_not_claim_nothing_changed() {
        let cleanup = || serde_json::json!({"cleanupFailure": "index.lock exists"});
        for commits in [false, true] {
            let (notice, page) = late_notice(commits, cleanup(), None).await;
            for text in [&notice, &page] {
                assert!(
                    text.contains("Checkout cleanup failed: index.lock exists"),
                    "{text}"
                );
                assert!(text.contains("does not show"), "{text}");
                assert!(!text.contains("changed nothing"), "{text}");
            }
            assert!(notice.contains("checkout settlement failed"), "{notice}");
        }
        let sealed = "c".repeat(40);
        let (notice, _) = late_notice(true, cleanup(), Some(&sealed)).await;
        assert!(
            notice.contains("Its commit cccccccccccc was not published"),
            "{notice}"
        );
        assert!(
            notice.contains("its commit was discarded and checkout settlement failed"),
            "{notice}"
        );
    }

    #[test]
    fn a_stored_late_report_without_checkout_settlement_reads_as_before() {
        for (commits, commit, publication) in [
            (
                true,
                serde_json::json!("c".repeat(40)),
                "Its commit cccccccccccc was not published, because the batch had already been settled and its branch released; re-run it if the work still matters.",
            ),
            (
                true,
                serde_json::Value::Null,
                "Nothing of it was published, because the batch had already been settled and its branch released; re-run it if the work still matters.",
            ),
            (
                false,
                serde_json::Value::Null,
                "It had no commit_msg, so it changed nothing.",
            ),
        ] {
            let batch = detached::testing::batch(detached::DetachedState::Lost, commits, None);
            let late = serde_json::from_value(serde_json::json!({
                "verdict": "succeeded", "machine": "exec-a", "receivedMs": 1, "commit": commit
            }))
            .unwrap();
            assert_eq!(
                detached::late_notice_sentence(&batch, &late),
                format!(
                    "Your run batch 'cargo test' ({}), settled lost at an earlier time (its machine's enrolment is gone), reported afterwards from exec-a: succeeded. {publication}",
                    batch.handle()
                )
            );
        }
    }

    #[tokio::test]
    async fn a_result_after_a_lost_settle_is_reported_and_never_published() {
        use cairn_core::runs::batches::{cancel, detached};
        let (orch, _base, _) = durable_env().await;
        let db = &orch.db.local;
        detached::insert(
            db,
            &detached::DetachedBatch {
                request_id: "request-1".into(),
                job_id: "job-1".into(),
                run_id: "run-1".into(),
                label: Some("echo".into()),
                identity: None,
                commits: true,
                holds_branch: true,
                state: detached::DetachedState::Running,
                verdict: None,
                output: None,
                commit_id: None,
                reason: "test".into(),
                lost_evidence: None,
                created_ms: 1,
                settled_ms: None,
                notified_ms: None,
                settlement: None,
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

        let report = cancel::cancel_batch(&orch, db, "request-1", "operator", Duration::ZERO).await;
        assert_eq!(report, cancel::CancelReport::SettledUnheld);
        let lost = detached::load(db, "request-1").await.unwrap().unwrap();
        assert_eq!(lost.state, detached::DetachedState::Lost);
        assert!(
            lost.lost_evidence
                .as_deref()
                .unwrap()
                .starts_with("cancelled by operator"),
            "{lost:?}"
        );

        let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        adopted::start(&orch);
        let sealed = "c".repeat(40);
        orch.fleet.handle_executor_message(
            "exec-a",
            1,
            result(completed(&orch, "late output", Some(&sealed))),
        );
        assert!(is_ack(&next_frame(&mut frames, is_ack).await));

        let late = detached::load(db, "request-1")
            .await
            .unwrap()
            .unwrap()
            .late_report
            .expect("the late result is recorded");
        assert_eq!(late.commit.as_deref(), Some(sealed.as_str()));
        assert_eq!(late.machine, "exec-a");
        let notices: Vec<String> = db
            .query_all(
                "SELECT id FROM suppressed_wakes WHERE source_ref='request-1' ORDER BY id",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            notices,
            vec![
                "run-batch:request-1".to_string(),
                "run-batch:request-1:late".to_string()
            ]
        );
        assert_eq!(
            adopted_state(&orch).await,
            None,
            "nothing was adopted, so nothing was published"
        );
    }

    #[tokio::test]
    async fn a_result_that_arrives_before_the_runner_can_decide_is_kept_until_it_can() {
        let (orch, base, _) = durable_env().await;
        park_record(&orch, &run_batch_record(&base, false)).await;
        let mut frames = orch
            .fleet
            .attach_reported_machine_for_test("exec-a", &[("request-1", "attempt-1")]);

        orch.fleet.handle_executor_message(
            "exec-a",
            1,
            result(completed(&orch, "early result", None)),
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            no_ack_pending(&mut frames),
            "nothing could decide, so nothing was acknowledged"
        );
        assert_eq!(adopted_state(&orch).await, None);

        adopted::start(&orch);
        assert!(is_ack(&next_frame(&mut frames, is_ack).await));
        assert!(resolution(&orch).await.contains("early result"));
    }

    #[tokio::test]
    async fn a_machine_that_reports_without_the_batch_resolves_it_as_lost() {
        let (orch, base, _) = durable_env().await;
        let mut record = run_batch_record(&base, false);
        let placed = PlacedOn {
            executor_id: "exec-a".into(),
            name: "exec-a".into(),
        };
        with_settlement(
            &mut record,
            PersistedSettlement::for_test(None, None, Some(placed.clone())),
        );
        park_record(&orch, &record).await;
        let _frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);

        adopted::judge_unheard(&orch).await;

        let resolution = resolution(&orch).await;
        assert_eq!(
            resolution,
            adopted::lost_text(
                &detached::handle_for(&orch, "request-1").await,
                Some(&placed),
                false
            )
        );
        assert!(resolution.contains("placed on exec-a"), "{resolution}");
    }

    fn report_at_work(orch: &Orchestrator, machine: &str, attempts: &[(&str, &str)]) {
        use cairn_fleet::handle::CoreFleetInternal2 as _;
        let mut connections = orch.fleet.lock_connections();
        let entry = connections
            .get_mut(machine)
            .expect("the machine is attached");
        Arc::make_mut(&mut entry.snapshot).executing_requests = attempts
            .iter()
            .map(
                |(request_id, attempt_id)| cairn_common::executor_protocol::ExecutingCellRequest {
                    attempt_id: (*attempt_id).into(),
                    ..cairn_fleet::testing::executing_fixture(request_id)
                },
            )
            .collect();
    }

    fn cancels(frames: &mut UnboundedReceiver<ExecutorMessage>) -> Vec<(String, String)> {
        let mut told = Vec::new();
        while let Ok(frame) = frames.try_recv() {
            if let ExecutorMessage::Cancel {
                request_id,
                attempt_id,
            } = frame
            {
                told.push((request_id, attempt_id));
            }
        }
        told.sort();
        told
    }

    async fn seed_request(orch: &Orchestrator, request_id: &str) {
        cairn_core::runs::batches::ledger::testing::seed(
            &orch.db.local,
            request_id,
            &format!("tool-of-{request_id}"),
            "job-1",
            "run-1",
            "p",
            1,
        )
        .await;
    }

    #[tokio::test]
    async fn a_batch_settled_lost_while_it_ran_is_cancelled_until_its_machine_stops_listing_it() {
        let (orch, base, _) = durable_env().await;
        let mut record = run_batch_record(&base, false);
        with_settlement(
            &mut record,
            PersistedSettlement::for_test(
                None,
                None,
                Some(PlacedOn {
                    executor_id: "exec-a".into(),
                    name: "exec-a".into(),
                }),
            ),
        );
        cairn_core::runs::batches::ledger::testing::seed(
            &orch.db.local,
            "request-1",
            &record.tool_use_id,
            "job-1",
            "run-1",
            "p",
            1,
        )
        .await;
        park_record(&orch, &record).await;
        adopted::judge_unheard(&orch).await;
        assert!(resolution(&orch).await.contains("outcome is unknown"));
        cairn_core::runs::batches::open_requests::close_ended(&orch).await;

        let mut frames = orch
            .fleet
            .attach_reported_machine_for_test("exec-a", &[("request-1", "attempt-1")]);
        report_at_work(&orch, "exec-a", &[("request-1", "attempt-1")]);
        let told = vec![("request-1".to_string(), "attempt-1".to_string())];
        for pass in ["first", "repeated"] {
            assert_eq!(adopted::cancel_unclaimed(&orch).await, 1, "{pass}");
            assert_eq!(cancels(&mut frames), told, "{pass}");
        }

        report_at_work(&orch, "exec-a", &[]);
        assert_eq!(
            adopted::cancel_unclaimed(&orch).await,
            0,
            "an attempt whose commands ended has nothing left to cancel"
        );
        assert!(cancels(&mut frames).is_empty());
    }

    #[tokio::test]
    async fn a_batch_cancelled_while_its_machine_was_away_is_cancelled_there_on_return() {
        use cairn_core::runs::batches::cancel;
        let (orch, _base, _) = durable_env().await;
        let db = &orch.db.local;
        seed_request(&orch, "request-1").await;
        detached::insert(
            db,
            &detached::DetachedBatch {
                job_id: "job-1".into(),
                run_id: "run-1".into(),
                lost_evidence: None,
                ..detached::testing::running("request-1")
            },
        )
        .await
        .unwrap();
        let report = cancel::cancel_batch(&orch, db, "request-1", "operator", Duration::ZERO).await;
        assert_eq!(report, cancel::CancelReport::SettledUnheld);
        cairn_core::runs::batches::open_requests::close_ended(&orch).await;

        let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        report_at_work(&orch, "exec-a", &[("request-1", "attempt-1")]);
        adopted::cancel_unclaimed(&orch).await;
        assert_eq!(
            cancels(&mut frames),
            vec![("request-1".to_string(), "attempt-1".to_string())]
        );
    }

    #[tokio::test]
    async fn work_something_still_waits_for_is_never_cancelled_as_unclaimed() {
        let (orch, base, _) = durable_env().await;
        let db = &orch.db.local;
        let act = cairn_common::requests::fenced_command_cell_request_id("act");
        let requests = [
            "request-1",
            "running",
            "parked",
            "publishing",
            "resolver",
            "live",
            "open",
            "lost",
            "settled",
            act.as_str(),
        ];
        for request_id in requests {
            seed_request(&orch, request_id).await;
        }
        db.execute(
            "UPDATE run_batch_requests SET \"end\"='detached', ended_ms=2 WHERE request_id<>'open'",
            (),
        )
        .await
        .unwrap();
        park_record(&orch, &run_batch_record(&base, false)).await;
        for (request_id, state) in [
            ("running", detached::DetachedState::Running),
            ("parked", detached::DetachedState::Parked),
            ("lost", detached::DetachedState::Lost),
            ("settled", detached::DetachedState::Settled),
        ] {
            detached::insert(
                db,
                &detached::DetachedBatch {
                    job_id: "job-1".into(),
                    run_id: "run-1".into(),
                    state,
                    ..detached::testing::running(request_id)
                },
            )
            .await
            .unwrap();
        }
        db.execute(
            "INSERT INTO run_batch_adopted_outcomes(request_id,attempt_id,job_id,executor_id,machine,outcome_json,state,received_ms) VALUES('publishing','a','job-1','exec-a','exec-a','{}','publishing',1)",
            (),
        )
        .await
        .unwrap();
        let _resolver = detached::LiveResolver::claim("resolver");
        let _live = detached::LiveBatch::claim_for_test("live");
        orch.fleet.register_operator_act(&act, "act", "exec-a");

        let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        report_at_work(
            &orch,
            "exec-a",
            &requests.map(|request_id| (request_id, if request_id == act { "act" } else { "a" })),
        );
        adopted::cancel_unclaimed(&orch).await;
        assert_eq!(
            cancels(&mut frames),
            vec![
                ("lost".to_string(), "a".to_string()),
                ("settled".to_string(), "a".to_string())
            ]
        );

        db.execute(
            "UPDATE agent_waits SET state='resolving' WHERE id='wait-1'",
            (),
        )
        .await
        .unwrap();
        report_at_work(&orch, "exec-a", &[("request-1", "a")]);
        assert_eq!(
            adopted::cancel_unclaimed(&orch).await,
            0,
            "its answer is still being delivered"
        );
    }

    #[tokio::test]
    async fn a_batch_its_machine_still_holds_stays_parked() {
        let (orch, base, _) = durable_env().await;
        park_record(&orch, &run_batch_record(&base, false)).await;
        let _frames = orch
            .fleet
            .attach_reported_machine_for_test("exec-a", &[("request-1", "attempt-1")]);
        orch.adoption.backdate_for_test(adopted::RELEASE_AFTER * 2);

        adopted::judge_unheard(&orch).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(wait_state(&orch).await, "pending");
    }

    #[tokio::test]
    async fn a_machine_that_stays_away_releases_the_call_and_settles_the_row_on_return() {
        let (orch, base, _) = durable_env().await;
        park_record(&orch, &run_batch_record(&base, false)).await;

        adopted::judge_unheard(&orch).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            wait_state(&orch).await,
            "pending",
            "before the bound, nothing moves"
        );

        orch.adoption.backdate_for_test(adopted::RELEASE_AFTER);
        adopted::judge_unheard(&orch).await;
        let resolution = resolution(&orch).await;
        assert_eq!(
            resolution,
            adopted::release_text(&detached::batch_handle(None, None, "request-1"), &[], false)
        );
        let (state, holds): (String, i64) = orch
            .db
            .local
            .query_one(
                "SELECT state, holds_branch FROM run_batch_detached WHERE request_id='request-1'",
                (),
                |r| Ok((r.text(0)?, r.i64(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            (state.as_str(), holds),
            ("running", 0),
            "the commitless batch survives without holding the branch"
        );

        let mut frames = orch
            .fleet
            .attach_reported_machine_for_test("exec-a", &[("request-1", "attempt-1")]);
        adopted::start(&orch);
        orch.fleet.handle_executor_message(
            "exec-a",
            1,
            result(completed(&orch, "finished while away", None)),
        );
        assert!(is_ack(&next_frame(&mut frames, is_ack).await));
        let mut settled = None;
        for _ in 0..400 {
            let row: (String, Option<String>) = orch
                .db
                .local
                .query_one(
                    "SELECT state, output FROM run_batch_detached WHERE request_id='request-1'",
                    (),
                    |r| Ok((r.text(0)?, r.opt_text(1)?)),
                )
                .await
                .unwrap();
            if row.0 == "settled" {
                settled = row.1;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            settled
                .as_deref()
                .is_some_and(|output| output.contains("finished while away")),
            "{settled:?}"
        );
        let notices: i64 = orch
                .db
                .local
                .query_one(
                    "SELECT COUNT(*) FROM suppressed_wakes WHERE source_kind='run_batch' AND source_ref='request-1'",
                    (),
                    |r| r.i64(0),
                )
                .await
                .unwrap();
        assert_eq!(notices, 1);
        assert_eq!(
            tool_result_count(&orch).await,
            1,
            "only the release answered the call"
        );
    }

    #[tokio::test]
    async fn a_local_batch_is_answered_with_the_restart_at_once() {
        let (orch, base, _) = durable_env().await;
        let mut record = run_batch_record(&base, true);
        with_settlement(
            &mut record,
            PersistedSettlement::for_test(
                Some("feat: x"),
                None,
                Some(PlacedOn {
                    executor_id: cairn_config::fleet::COLOCATED_EXECUTOR_ID.into(),
                    name: "local".into(),
                }),
            ),
        );
        park_record(&orch, &record).await;

        adopted::judge_unheard(&orch).await;
        let resolution = resolution(&orch).await;
        assert_eq!(
            resolution,
            adopted::local_restart_text(&detached::handle_for(&orch, "request-1").await, true)
        );
        assert!(resolution.contains("request-1") && resolution.contains("`local`"));
    }
}
fn host_batch_record(base: &Record, commits: bool) -> Record {
    let mut record = run_batch_record(base, commits);
    if let Condition::RunBatch { host, .. } = &mut record.condition {
        *host = true;
    }
    record
}
async fn recovering_env() -> (Orchestrator, Record) {
    let (mut orch, base, _) = durable_env().await;
    orch.startup_readiness = cairn_core::internal::orchestrator::StartupReadiness::pending();
    register_warm(&orch);
    (orch, base)
}
async fn assert_host_restart_answered_once(orch: &Orchestrator) {
    let (state, resolution, _) = wait_row(orch, "wait-1").await;
    assert_eq!(state, "resolved");
    assert_eq!(
        resolution,
        Some(adopted::host_restart_text(
            &detached::handle_for(orch, "request-1").await
        ))
    );
    assert!(stored_is_error(&orch.db.local, "wait-1").await.unwrap());
    assert_eq!(tool_result_errors(orch).await, vec![true]);
    assert_eq!(wait_resolved_turns(orch).await.len(), 1);
}
#[tokio::test]
async fn a_sweep_during_startup_recovery_leaves_a_host_batch_with_a_dead_claim_to_be_answered_once()
{
    let (orch, base) = recovering_env().await;
    insert(&orch.db.local, &host_batch_record(&base, false))
        .await
        .unwrap();
    assert!(claim_result_delivery(&orch.db.local, "wait-1")
        .await
        .unwrap());

    adopted::judge_unheard(&orch).await;
    assert_eq!(wait_state(&orch).await, "pending");
    assert!(tool_results(&orch).await.is_empty());

    reconcile(&orch).await;
    orch.startup_readiness.mark_ready();
    adopted::judge_unheard(&orch).await;
    assert_host_restart_answered_once(&orch).await;
}
#[tokio::test]
async fn a_sweep_during_startup_recovery_leaves_a_held_host_batch_to_park_first() {
    let (orch, base) = recovering_env().await;
    insert_as(
        &orch.db.local,
        &host_batch_record(&base, false),
        Establish::Hold,
    )
    .await
    .unwrap();
    let before = turn_state_of(&orch, "pred-turn").await;

    adopted::judge_unheard(&orch).await;
    assert_eq!(wait_state(&orch).await, "pending");
    assert_eq!(turn_state_of(&orch, "pred-turn").await, before);

    reconcile(&orch).await;
    assert_eq!(turn_state_of(&orch, "pred-turn").await, "yielded");
    orch.startup_readiness.mark_ready();
    adopted::judge_unheard(&orch).await;
    assert_host_restart_answered_once(&orch).await;
}
#[tokio::test]
async fn a_host_batch_whose_end_was_recorded_answers_with_that_record_after_a_restart() {
    for lost in [false, true] {
        let (orch, base) = recovering_env().await;
        insert(&orch.db.local, &host_batch_record(&base, false))
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "INSERT INTO run_batch_detached(request_id,job_id,run_id,commits,holds_branch,state,verdict,output,reason,lost_evidence,created_ms,settled_ms)
                 VALUES('request-1','job-1','run-1',0,0,?1,?2,?3,'its turn ended',?4,1,2)",
                if lost {
                    params!["lost", None::<&str>, None::<&str>, Some("the recorded evidence")]
                } else {
                    params!["settled", Some("succeeded"), Some("the recorded result"), None::<&str>]
                },
            )
            .await
            .unwrap();
        let expected = if lost {
            let batch = detached::load(&orch.db.local, "request-1")
                .await
                .unwrap()
                .unwrap();
            detached::lost_wait_text(&batch)
        } else {
            "the recorded result".to_string()
        };

        reconcile(&orch).await;
        orch.startup_readiness.mark_ready();
        adopted::judge_unheard(&orch).await;

        let (state, resolution, _) = wait_row(&orch, "wait-1").await;
        assert_eq!(state, "resolved", "lost: {lost}");
        assert_eq!(resolution, Some(expected));
        assert_eq!(tool_result_errors(&orch).await, vec![lost]);
    }
}
#[tokio::test]
async fn the_scheduler_answers_a_host_batch_as_soon_as_startup_recovery_finishes() {
    let (orch, base) = recovering_env().await;
    insert(&orch.db.local, &host_batch_record(&base, false))
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "INSERT INTO run_batch_adopted_outcomes(request_id,attempt_id,job_id,executor_id,machine,outcome_json,state,received_ms,report,verdict)
             VALUES('first-pass','attempt-1','job-1','exec-a','exec-a','{}','published',1,'done','succeeded')",
            (),
        )
        .await
        .unwrap();
    reconcile(&orch).await;

    orch.spawn_durable_wait_scheduler();
    let mut first_pass_ran = false;
    for _ in 0..400 {
        first_pass_ran = orch
            .db
            .local
            .query_opt_i64(
                "SELECT 1 FROM run_batch_adopted_outcomes WHERE request_id='first-pass' AND state='delivered'",
                (),
            )
            .await
            .unwrap()
            .is_some();
        if first_pass_ran {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(first_pass_ran, "the first pass drives the adopted result");
    assert_eq!(wait_state(&orch).await, "pending");

    orch.startup_readiness.mark_ready();
    // WHY: the next periodic pass is 30 seconds away, past this wait's 10-second bound.
    await_wait_state(&orch, "wait-1", "resolved").await;
    assert_host_restart_answered_once(&orch).await;
}
#[tokio::test]
async fn a_pending_host_run_batch_resolves_to_a_typed_host_restart() {
    let (orch, base, _) = durable_env().await;
    register_warm(&orch);
    insert(&orch.db.local, &host_batch_record(&base, false))
        .await
        .unwrap();

    reconcile(&orch).await;
    assert_eq!(wait_state(&orch).await, "pending");
    adopted::judge_unheard(&orch).await;
    assert_host_restart_answered_once(&orch).await;

    let resolution = orch
        .db
        .local
        .query_one(
            "SELECT resolution_json FROM agent_waits WHERE id='wait-1'",
            (),
            |r| r.text(0),
        )
        .await
        .unwrap();
    assert!(
        resolution.contains("/requests/request-1"),
        "a run with no recorded call is named by its request: {resolution}"
    );
    let detached: i64 = orch
        .db
        .local
        .query_one("SELECT COUNT(*) FROM run_batch_detached", (), |r| r.i64(0))
        .await
        .unwrap();
    assert_eq!(detached, 0);
}
#[tokio::test]
async fn conversion_keeps_a_batchs_identity_and_verdict_only_scope() {
    let (orch, base, _) = durable_env().await;
    let mut record = run_batch_record(&base, false);
    if let Condition::RunBatch {
        identity,
        verdict_only,
        ..
    } = &mut record.condition
    {
        *identity = Some("same-batch".into());
        *verdict_only = true;
    }
    assert!(!record.condition.holds_branch());
    insert(&orch.db.local, &record).await.unwrap();
    assert!(
        mark_abandoned(&orch.db.local, "wait-1", AbandonCause::Superseded)
            .await
            .unwrap()
    );
    let (identity, holds): (Option<String>, i64) = orch
        .db
        .local
        .query_one(
            "SELECT identity, holds_branch FROM run_batch_detached WHERE request_id='request-1'",
            (),
            |r| Ok((r.opt_text(0)?, r.i64(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(identity.as_deref(), Some("same-batch"));
    assert_eq!(holds, 0, "a verdict-only batch never holds its branch");
}
async fn boundary_hold(
    orch: &Orchestrator,
) -> Option<cairn_core::internal::orchestrator::base_advance::InflightRunBatch> {
    cairn_core::internal::orchestrator::base_advance::inflight_run_batch_on_branch(
        &orch.db.local,
        "job-1",
        "agent/held",
    )
    .await
    .unwrap()
}
async fn put_job_on_held_branch(orch: &Orchestrator) {
    orch.db
        .local
        .execute("UPDATE jobs SET branch='agent/held' WHERE id='job-1'", ())
        .await
        .unwrap();
}
#[tokio::test]
async fn an_abandoned_waits_running_batch_holds_its_branch_until_it_settles() {
    let (orch, base, _) = durable_env().await;
    put_job_on_held_branch(&orch).await;
    let record = run_batch_record(&base, true);
    insert(&orch.db.local, &record).await.unwrap();
    let parked = boundary_hold(&orch).await.expect("the open wait holds it");
    assert_eq!(parked.request_id, "request-1");
    assert_eq!(parked.detached_because, None);

    assert!(abandon(
        &orch,
        &orch.db.local,
        &SuspendedCall::of(&record),
        AbandonCause::Superseded
    )
    .await
    .unwrap());
    assert_eq!(wait_state(&orch).await, "cancelled");

    let held = boundary_hold(&orch)
        .await
        .expect("an abandoned wait does not end its running batch's hold");
    assert_eq!(held.request_id, "request-1");
    assert_eq!(
        held.detached_because.as_deref(),
        Some(SUPERSEDED_WHILE_RUNNING)
    );

    detached::settle_answered_inline(&orch, &orch.db.local, "request-1", "passed", "done").await;
    assert_eq!(
        boundary_hold(&orch).await,
        None,
        "the batch's settlement is what releases the branch"
    );
}
#[tokio::test]
async fn a_stop_keeps_a_running_batchs_branch_hold_until_it_settles() {
    let (orch, base, _) = durable_env().await;
    put_job_on_held_branch(&orch).await;
    insert(&orch.db.local, &run_batch_record(&base, true))
        .await
        .unwrap();
    let mut verdict_only = Record {
        id: "wait-verdict".into(),
        tool_use_id: "tool-verdict".into(),
        ..run_batch_record(&base, false)
    };
    if let Condition::RunBatch {
        request_id,
        verdict_only: only,
        ..
    } = &mut verdict_only.condition
    {
        *request_id = "request-verdict".into();
        *only = true;
    }
    insert(&orch.db.local, &verdict_only).await.unwrap();

    cancel_run_waits_for_stop(
        &orch.db.local,
        "run-1",
        cairn_core_base::handoff::WithdrawalCause::OperatorStop,
    )
    .await
    .unwrap();
    assert_eq!(wait_state(&orch).await, "cancelled");
    assert_eq!(active_wait_count(&orch).await, 0);

    let held = boundary_hold(&orch)
        .await
        .expect("a stopped run's committing batch still holds its branch");
    assert_eq!(held.request_id, "request-1");
    assert_eq!(
        held.detached_because.as_deref(),
        Some(STOPPED_WHILE_RUNNING)
    );
    let verdict = detached::load(&orch.db.local, "request-verdict")
        .await
        .unwrap()
        .expect("the verdict-only machine batch keeps its lifecycle record");
    assert!(
        !verdict.holds_branch,
        "a verdict-only batch holds no branch"
    );
    assert_eq!(verdict.state, detached::DetachedState::Running);

    detached::settle_answered_inline(
        &orch,
        &orch.db.local,
        "request-1",
        "cancelled",
        "cancelled by the stop",
    )
    .await;
    assert_eq!(boundary_hold(&orch).await, None);
}
#[tokio::test]
async fn a_run_batch_has_no_pollable_wait_condition() {
    let (orch, base, _) = durable_env().await;
    let record = run_batch_record(&base, false);
    owned_wait::trigger(orch.clone(), orch.db.local.clone(), record)
        .await
        .unwrap_err();
}
type RecordedToolCall = (Option<serde_json::Value>, Option<String>, Option<String>);
type RecordedTaskUpdate = (String, serde_json::Value, Option<String>);
#[derive(Default)]
struct FakeMcpGateway {
    calls: Mutex<Vec<RecordedToolCall>>,
    call_outcomes: Mutex<VecDeque<McpCallOutcome>>,
    fail_call_after_dispatch: AtomicBool,
    task_outcomes: Mutex<VecDeque<Result<McpTaskOutcome, String>>>,
    task_polls: Mutex<Vec<String>>,
    updates: Mutex<Vec<RecordedTaskUpdate>>,
    fail_update_after_dispatch: AtomicBool,
}
#[async_trait]
impl McpGateway for FakeMcpGateway {
    async fn list_tools(
        &self,
        _: &str,
        _: &str,
        _: &cairn_core::security::BrokeredMcpConfig,
    ) -> Result<McpToolCatalog, String> {
        Ok(McpToolCatalog::default())
    }
    async fn list_resources(
        &self,
        _: &str,
        _: &str,
        _: &cairn_core::security::BrokeredMcpConfig,
    ) -> Result<Vec<McpResourceDef>, String> {
        Ok(vec![])
    }
    async fn read_resource(
        &self,
        _: &str,
        _: &str,
        _: &cairn_core::security::BrokeredMcpConfig,
        _: &str,
    ) -> Result<String, String> {
        Ok(String::new())
    }
    async fn call_tool_once(
        &self,
        _: &str,
        _: &str,
        _: &cairn_core::security::BrokeredMcpConfig,
        _: &str,
        _: serde_json::Value,
        input: Option<serde_json::Value>,
        request_state: Option<String>,
        _: Option<u32>,
        operation_id: Option<&str>,
        _: Option<cairn_core::internal::gateway::McpProgressSink>,
    ) -> Result<McpCallOutcome, String> {
        self.calls
            .lock()
            .unwrap()
            .push((input, request_state, operation_id.map(str::to_owned)));
        if self.fail_call_after_dispatch.swap(false, Ordering::SeqCst) {
            return Err("injected crash after tools/call dispatch".into());
        }
        self.call_outcomes
            .lock()
            .unwrap()
            .pop_front()
            .ok_or_else(|| "unexpected tool retry".into())
    }
    async fn get_task(
        &self,
        _: &str,
        _: &str,
        _: &cairn_core::security::BrokeredMcpConfig,
        task_id: &str,
    ) -> Result<McpTaskOutcome, String> {
        self.task_polls.lock().unwrap().push(task_id.into());
        self.task_outcomes
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Err("task was lost".into()))
    }
    async fn update_task(
        &self,
        _: &str,
        _: &str,
        _: &cairn_core::security::BrokeredMcpConfig,
        task_id: &str,
        input: serde_json::Value,
        operation_id: Option<&str>,
    ) -> Result<(), String> {
        self.updates
            .lock()
            .unwrap()
            .push((task_id.into(), input, operation_id.map(str::to_owned)));
        if self
            .fail_update_after_dispatch
            .swap(false, Ordering::SeqCst)
        {
            return Err("injected crash after tasks/update dispatch".into());
        }
        Ok(())
    }
    async fn close_session(&self, _: &str) {}
}
fn mcp_state() -> mcp_continuation::McpContinuationState {
    mcp_continuation::McpContinuationState {
        server: "fake".into(),
        session_key: "job-1".into(),
        config: serde_json::from_value(serde_json::json!({})).unwrap(),
        tool: "durable".into(),
        arguments: serde_json::json!({"original": true}),
        request_state: None,
        timeout_ms: None,
        pending_operation: None,
        pending_input_requests: None,
        task_input_pending: false,
        mrtr_round: 0,
        pending_prompt_id: None,
        task: None,
        next_poll_at_ms: None,
        deadline_ms: None,
        notes: Vec::new(),
    }
}
async fn drive_mcp_until_terminal(orch: Orchestrator, db: Arc<LocalDb>, record: Record) -> String {
    loop {
        match mcp_continuation::drive(orch.clone(), db.clone(), record.clone()).await {
            mcp_continuation::DriveOutcome::Terminal(result) => return result,
            mcp_continuation::DriveOutcome::Pending => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }
}
async fn answer_latest_prompt(orch: &Orchestrator, answer: serde_json::Value) -> String {
    let prompt_id = loop {
        if let Ok(id) = orch.db.local.query_one(
                "SELECT id FROM prompts WHERE mcp_wait_id='wait-1' ORDER BY created_at DESC LIMIT 1", (), |r| r.text(0)
            ).await { break id; }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let encoded = answer.to_string();
    let answers = cairn_core::models::question::PromptAnswers::new(
        1,
        vec![cairn_core::models::question::QuestionAnswer {
            index: 0,
            answer: encoded.clone(),
            selections: Vec::new(),
        }],
    )
    .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE prompts SET response=?1, answered_at=1 WHERE id=?2",
            (answers.to_stored(), prompt_id.clone()),
        )
        .await
        .unwrap();
    let _ = orch.prompt_responses.send((
        prompt_id.clone(),
        cairn_core_base::resource_support::values::AnsweredPrompt {
            resolution: cairn_core::models::question::PromptResolution::Answered(answers),
            rendered: encoded.clone(),
            framed: encoded,
            uri: None,
        },
    ));
    prompt_id
}
async fn leave_prompt_pending_after_host_loss(orch: &Orchestrator, record: &Record) -> String {
    let driver = cairn_common::task::spawn(drive_mcp_until_terminal(
        orch.clone(),
        orch.db.local.clone(),
        record.clone(),
    ));
    let prompt_id = loop {
        if let Ok(id) = orch.db.local.query_one(
                "SELECT id FROM prompts WHERE mcp_wait_id='wait-1' ORDER BY created_at DESC LIMIT 1", (), |r| r.text(0)
            ).await {
                let persisted = mcp_continuation::load(&orch.db.local, "wait-1")
                    .await
                    .unwrap()
                    .and_then(|state| state.pending_prompt_id);
                if persisted.as_deref() == Some(id.as_str()) {
                    break id;
                }
            }
        tokio::task::yield_now().await;
    };
    driver.abort();
    let _ = driver.await;
    prompt_id
}
async fn wait_for_reconciled_resolution(orch: &Orchestrator) {
    for _ in 0..200 {
        mcp_continuation::scheduler_tick(orch).await;
        if wait_state(orch).await == "resolved" {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("restart reconciliation did not resolve the MCP wait");
}
#[test]
fn every_condition_kind_is_its_serde_tag() {
    for condition in [
        Condition::Duration,
        Condition::Terminal {
            uri: "cairn:~/terminal/t".into(),
            slug: "t".into(),
            owner: None,
            on: TerminalWaitEvent::Exit,
            phrase: None,
        },
        Condition::Checks {
            uri: "cairn:~/checks".into(),
            job_id: "job-1".into(),
            suite: None,
            own: false,
        },
        Condition::CheckRequests {
            uri: "cairn:~/checks/requests".into(),
            project_id: "p".into(),
            ids: vec![],
        },
        Condition::Batch {
            uri: "cairn:~/batches/3".into(),
            request_id: "request-1".into(),
            job_id: "job-1".into(),
            project: "prj".into(),
        },
        Condition::McpContinuation { state: mcp_state() },
        run_batch_condition(false, None),
        Condition::OperatorRequest {
            request_id: "request-1".into(),
            contribution_id: None,
            settled_attempts: vec![],
        },
        Condition::ArtifactGate {
            artifact_job_id: "job-1".into(),
            output_name: "proposal".into(),
            version: 2,
            artifact_uri: "cairn://p/prj/1/1/lead/proposal".into(),
        },
    ] {
        let json = serde_json::to_value(&condition).unwrap();
        assert_eq!(json["kind"], condition.kind(), "{json}");
    }
}
async fn query_plan(db: &LocalDb, sql: String) -> Vec<String> {
    db.read(move |conn| {
        let sql = format!("EXPLAIN QUERY PLAN {sql}");
        Box::pin(async move {
            let mut rows = conn.query(&sql, ()).await?;
            let mut steps = Vec::new();
            while let Some(row) = rows.next().await? {
                steps.push(row.text(3)?);
            }
            Ok(steps)
        })
    })
    .await
    .unwrap()
}
fn due_sql_with_literals(sql: &str) -> String {
    sql.replace("?1", "1000000")
        .replace("?2", "1000")
        .replace("?3", "64")
}
#[tokio::test]
async fn scheduler_and_sweep_reads_use_their_partial_indexes() {
    use mcp_continuation::{DUE_SQL, LOAD_RECORD_SQL, REFERENCE_DUE_SQL};
    let (orch, _, _) = durable_env().await;
    let db = &orch.db.local;

    let reference = query_plan(db, due_sql_with_literals(REFERENCE_DUE_SQL)).await;
    eprintln!("reference due plan:\n{}", reference.join("\n"));
    let due = query_plan(db, due_sql_with_literals(DUE_SQL)).await;
    eprintln!("due_wait_ids plan:\n{}", due.join("\n"));
    assert!(
        due.iter()
            .any(|step| step.contains("idx_agent_waits_mcp_due")),
        "{due:#?}"
    );
    assert!(
        !due.iter()
            .any(|step| step.starts_with("SCAN agent_waits") && !step.contains("INDEX")),
        "the tick must not scan the table: {due:#?}"
    );
    assert!(
        !due.iter().any(|step| step.starts_with("SCAN prompts")),
        "the awaited prompt is probed by primary key: {due:#?}"
    );

    let sweep = query_plan(db, STALE_RESOLVING_SQL.replace("?1", "1000")).await;
    eprintln!("sweep plan:\n{}", sweep.join("\n"));
    assert!(
        sweep
            .iter()
            .any(|step| step.contains("idx_agent_waits_resolving")),
        "{sweep:#?}"
    );

    let orphaned = query_plan(db, ORPHANED_PENDING_SQL.replace("?1", "1000")).await;
    assert!(
        orphaned
            .iter()
            .any(|step| step.contains("idx_agent_waits_pending_owned")),
        "{orphaned:#?}"
    );

    let load = query_plan(db, LOAD_RECORD_SQL.replace("?1", "'wait-1'")).await;
    assert!(
        load.iter()
            .any(|step| step.contains("sqlite_autoindex_agent_waits_1")),
        "a pending lookup by id must stay on the primary key: {load:#?}"
    );
}
async fn answer_through_the_real_path(orch: &Orchestrator, prompt_id: &str) {
    let answers = cairn_core::models::question::PromptAnswers::new(
        1,
        vec![cairn_core::models::question::QuestionAnswer {
            index: 0,
            answer: r#"{"approval":true}"#.into(),
            selections: Vec::new(),
        }],
    )
    .unwrap();
    cairn_core::authorization::prompts::answer_prompt_id(
        orch,
        prompt_id,
        answers,
        cairn_core::turns::queries::ResolutionProvenance::new(
            cairn_common::identity::AppearanceTransport::ResourcePatch,
            Some("operator:test".into()),
        ),
    )
    .await
    .unwrap();
}
async fn awaiting_mcp_answer() -> (Orchestrator, String, Arc<FakeMcpGateway>) {
    let (orch, mut record, _) = durable_env().await;
    register_warm(&orch);
    let gateway = Arc::new(FakeMcpGateway::default());
    gateway
        .call_outcomes
        .lock()
        .unwrap()
        .push_back(McpCallOutcome::Complete(McpToolCallResult::from_text(
            "answered",
        )));
    assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());
    let mut state = mcp_state();
    state.pending_input_requests = Some(serde_json::json!([{"id":"approval"}]));
    record.condition = Condition::McpContinuation { state };
    record.deadline = None;
    insert(&orch.db.local, &record).await.unwrap();
    let prompt_id = leave_prompt_pending_after_host_loss(&orch, &record).await;
    (orch, prompt_id, gateway)
}
async fn due_now(orch: &Orchestrator) -> Vec<String> {
    let after_handoff = chrono::Utc::now().timestamp_millis() + 2_000;
    mcp_continuation::due_wait_ids(&orch.db.local, after_handoff)
        .await
        .unwrap()
}
#[tokio::test]
async fn a_committed_answer_to_the_awaited_prompt_makes_its_wait_due() {
    let (orch, prompt_id, gateway) = awaiting_mcp_answer().await;
    assert!(!due_now(&orch).await.contains(&"wait-1".to_string()));

    answer_through_the_real_path(&orch, &prompt_id).await;
    assert!(due_now(&orch).await.contains(&"wait-1".to_string()));

    wait_for_reconciled_resolution(&orch).await;
    assert_eq!(gateway.calls.lock().unwrap().len(), 1);
    assert_eq!(tool_result_count(&orch).await, 1);
}
#[tokio::test]
async fn an_answer_committed_across_a_restart_is_found_from_the_row() {
    let (orch, prompt_id, gateway) = awaiting_mcp_answer().await;
    answer_through_the_real_path(&orch, &prompt_id).await;

    reconcile(&orch).await;
    let (pending_prompt, due_at) = orch
        .db
        .local
        .query_one(
            "SELECT pending_prompt_id,due_at_ms FROM agent_waits WHERE id='wait-1'",
            (),
            |row| Ok((row.opt_text(0)?, row.opt_i64(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(pending_prompt.as_deref(), Some(prompt_id.as_str()));
    assert!(
        due_at.is_some_and(|at| at > chrono::Utc::now().timestamp_millis()),
        "its own state makes it due only at its deadline; the answer is what makes it due now"
    );

    wait_for_reconciled_resolution(&orch).await;
    assert_eq!(gateway.calls.lock().unwrap().len(), 1);
    assert_eq!(tool_result_count(&orch).await, 1);
    assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
}
fn production_portion(source: &str) -> String {
    let bytes = source.as_bytes();
    let mut kept = String::new();
    let mut from = 0;
    while let Some(at) = source[from..].find("#[cfg(test)]") {
        let start = from + at;
        let after = source[start + "#[cfg(test)]".len()..].trim_start();
        let after = after
            .strip_prefix("pub(crate) ")
            .or_else(|| after.strip_prefix("pub(super) "))
            .or_else(|| after.strip_prefix("pub "))
            .unwrap_or(after);
        let header_end = after.find(['{', ';']).unwrap_or(after.len());
        if !after.starts_with("mod ") || !after[header_end..].starts_with('{') {
            kept.push_str(&source[from..start + 1]);
            from = start + 1;
            continue;
        }
        kept.push_str(&source[from..start]);
        let mut i = source.len() - after.len() + header_end;
        let mut depth = 0_usize;
        while i < bytes.len() {
            match bytes[i] {
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        i += 1;
                        break;
                    }
                }
                b'\'' if bytes.get(i + 2) == Some(&b'\'') => i += 2,
                b'r' if bytes.get(i + 1) == Some(&b'#') && bytes.get(i + 2) == Some(&b'"') => {
                    i += source[i + 3..]
                        .find("\"#")
                        .map_or(bytes.len(), |end| end + 4);
                }
                b'"' => {
                    i += 1;
                    while i < bytes.len() && bytes[i] != b'"' {
                        i += if bytes[i] == b'\\' { 2 } else { 1 };
                    }
                }
                _ => {}
            }
            i += 1;
        }
        from = i.min(bytes.len());
    }
    kept.push_str(&source[from..]);
    kept
}
fn agent_wait_writes(source: &str) -> Vec<&str> {
    let bytes = source.as_bytes();
    let mut statements = Vec::new();
    for needle in ["INSERT INTO agent_waits", "UPDATE agent_waits"] {
        let mut from = 0;
        while let Some(at) = source[from..].find(needle) {
            let start = from + at;
            let mut end = start;
            while end < bytes.len() && bytes[end] != b'"' {
                end += if bytes[end] == b'\\' { 2 } else { 1 };
            }
            statements.push(&source[start..end.min(bytes.len())]);
            from = start + needle.len();
        }
    }
    statements
}
#[test]
fn only_the_condition_writer_writes_a_waits_condition() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut writers = Vec::new();
    let mut dirs = vec![root.clone()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
                continue;
            }
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            if !name.ends_with(".rs") || name.ends_with("_tests.rs") {
                continue;
            }
            let source = std::fs::read_to_string(&path).unwrap();
            for statement in agent_wait_writes(&production_portion(&source)) {
                if statement.contains("condition_json") || statement.contains("deadline_ms") {
                    writers.push((
                        path.strip_prefix(&root).unwrap().display().to_string(),
                        statement.to_string(),
                    ));
                }
            }
        }
    }
    let mut found: Vec<&str> = writers.iter().map(|(_, sql)| sql.as_str()).collect();
    found.sort_unstable();
    let mut expected = vec![INSERT_WAIT_SQL, STORE_CONDITION_SQL];
    expected.sort_unstable();
    assert_eq!(found, expected, "{writers:#?}");
    for sql in expected {
        for column in ["kind", "due_at_ms", "next_poll_at_ms", "pending_prompt_id"] {
            assert!(sql.contains(column), "{sql} must write {column}");
        }
    }
}
fn owned_goal_reply(status: &str) -> Result<serde_json::Value, String> {
    Ok(serde_json::json!({"result":{"goal":{
        "threadId":"native-thread", "objective":"finish assigned issue",
        "status":status, "tokenBudget":null, "tokensUsed":0,
        "timeUsedSeconds":0, "createdAt":1, "updatedAt":2
    }}}))
}
type OwnedGoalRequests = Arc<Mutex<Vec<serde_json::Value>>>;
async fn owned_goal_env() -> (Orchestrator, Record, OwnedGoalRequests, Arc<Mutex<String>>) {
    let (orch, base, _) = durable_env().await;
    let record = Record {
        id: cairn_common::ids::mint_child(&base.run_id),
        ..run_batch_record(&base, false)
    };
    let requests = Arc::new(Mutex::new(Vec::new()));
    let goal_status = Arc::new(Mutex::new("active".to_string()));
    let provider_goal = goal_status.clone();
    let client = Arc::new(
        cairn_models::codex::app_server::AppServerClient::for_test_responding(
            move |request| match request["method"].as_str().unwrap() {
                "thread/goal/get" => owned_goal_reply(&provider_goal.lock().unwrap()),
                "thread/goal/set" => {
                    let status = request["params"]["status"].as_str().unwrap().to_string();
                    *provider_goal.lock().unwrap() = status.clone();
                    owned_goal_reply(&status)
                }
                "turn/interrupt" => Ok(serde_json::Value::Null),
                "turn/start" => Ok(
                    serde_json::json!({"result":{"turn":{"id":cairn_common::ids::mint_child("provider")}}}),
                ),
                method => Err(format!("unexpected owned-goal fixture method: {method}")),
            },
            requests.clone(),
        ),
    );
    let stdin: Box<dyn cairn_core::internal::agent_process::process::SessionControl> =
        Box::new(cairn_models::session::codex::CodexControl::new(
            client,
            "native-thread".into(),
            "/tmp/project".into(),
            None,
            None,
            None,
            Arc::new(Mutex::new(Some("provider-predecessor".into()))),
        ));
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(stdin))),
        Some(record.session_id.clone()),
        Some(record.job_id.clone()),
    );
    handle.backend = Some("codex".into());
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register(record.run_id.clone(), handle);
    orch.process_state
        .set_current_turn_id(&record.run_id, Some(&record.turn_id));
    (orch, record, requests, goal_status)
}
fn owned_prompts(requests: &OwnedGoalRequests) -> Vec<String> {
    requests
        .lock()
        .unwrap()
        .iter()
        .filter(|request| request["method"] == "turn/start")
        .map(|request| {
            request["params"]["input"][0]["text"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect()
}
fn owned_active_requests(requests: &OwnedGoalRequests) -> usize {
    requests
        .lock()
        .unwrap()
        .iter()
        .filter(|request| {
            request["method"] == "thread/goal/set" && request["params"]["status"] == "active"
        })
        .count()
}
fn refuse_owned_turn_starts(
    orch: &Orchestrator,
    record: &Record,
    requests: &OwnedGoalRequests,
    replies: Vec<Result<serde_json::Value, String>>,
) -> Arc<AtomicBool> {
    let replies = Mutex::new(std::collections::VecDeque::from(replies));
    let late_turn = Arc::new(AtomicBool::new(false));
    let late = late_turn.clone();
    let client = Arc::new(
        cairn_models::codex::app_server::AppServerClient::for_test_responding(
            move |request| {
                match request["method"].as_str().unwrap() {
                "thread/goal/get" => Ok(serde_json::json!({"result":{"goal":null}})),
                "turn/interrupt" => {
                    if request["params"]["turnId"] == "late" {
                        late.store(false, Ordering::SeqCst);
                    }
                    Ok(serde_json::Value::Null)
                }
                "thread/read" => {
                    let turns = if late.load(Ordering::SeqCst) {
                        serde_json::json!([{"id":"late","status":"inProgress"}])
                    } else {
                        serde_json::json!([])
                    };
                    Ok(serde_json::json!({"result":{"thread":{"id":"native-thread","turns":turns}}}))
                }
                "turn/start"
                    if request["params"]["input"][0]["text"]
                        .as_str()
                        .is_some_and(|text| text.chars().count() > 1 << 20) =>
                {
                    Ok(serde_json::json!({"error":{"code":-32602,"message":"Input exceeds the maximum length of 1048576 characters."}}))
                }
                "turn/start" => replies.lock().unwrap().pop_front().unwrap_or_else(|| {
                    Ok(serde_json::json!({"result":{"turn":{"id":cairn_common::ids::mint_child("provider")}}}))
                }),
                method => Err(format!("unexpected refused-turn fixture method: {method}")),
            }
            },
            requests.clone(),
        ),
    );
    let stdin: Box<dyn cairn_core::internal::agent_process::process::SessionControl> =
        Box::new(cairn_models::session::codex::CodexControl::new(
            client,
            "native-thread".into(),
            "/tmp/project".into(),
            None,
            None,
            None,
            Arc::new(Mutex::new(Some("provider-predecessor".into()))),
        ));
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(stdin))),
        Some(record.session_id.clone()),
        Some(record.job_id.clone()),
    );
    handle.backend = Some("codex".into());
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register(record.run_id.clone(), handle);
    orch.process_state
        .set_current_turn_id(&record.run_id, Some(&record.turn_id));
    late_turn
}
fn turn_start_refusal() -> Result<serde_json::Value, String> {
    Ok(serde_json::json!({"error":{"code":-32600,"message":"thread is not ready"}}))
}
fn waited_batch(record: &Record) -> Record {
    Record {
        condition: Condition::Batch {
            uri: "cairn://p/prj/1/1/builder/calls/7".into(),
            request_id: "waited-request".into(),
            job_id: record.job_id.clone(),
            project: "prj".into(),
        },
        ..record.clone()
    }
}
async fn park_waited_batch(orch: &Orchestrator, record: &Record) {
    assert!(
        suspend(orch, &orch.db.local, record)
            .await
            .unwrap()
            .parked()
            .await
    );
}
#[tokio::test]
async fn an_oversized_wait_result_resumes_with_its_end_and_the_address_of_the_rest() {
    let (orch, record, requests, _) = owned_goal_env().await;
    let record = waited_batch(&record);
    park_waited_batch(&orch, &record).await;
    let result = format!(
        "Batch settled: failed.\n{}error: the final failure\n",
        "noisy build line\n".repeat(140_000)
    );
    assert!(result.len() > 2_000_000);
    drive_resolution(&orch, &orch.db.local, &record, &result, false).await;
    let prompts = owned_prompts(&requests);
    assert_eq!(prompts.len(), 1);
    assert!(prompts[0].len() <= 110_000, "{}", prompts[0].len());
    for expected in [
        "Batch settled: failed.",
        "error: the final failure",
        "elided",
        "cairn://p/prj/1/1/builder/calls/7",
    ] {
        assert!(prompts[0].contains(expected), "missing {expected}");
    }
    assert_eq!(
        load_resolution(&orch.db.local, &record.id)
            .await
            .unwrap()
            .unwrap()
            .1
            .as_deref(),
        Some(result.as_str()),
        "only the prompt is cut"
    );
}
#[tokio::test]
async fn a_refused_resume_is_retried_and_delivered_once() {
    let (orch, record, requests, _) = owned_goal_env().await;
    refuse_owned_turn_starts(&orch, &record, &requests, vec![turn_start_refusal()]);
    let record = waited_batch(&record);
    park_waited_batch(&orch, &record).await;
    crate::common::enqueue_steer(&orch.db.local, "q-1", "a folded message").await;
    orch.db
        .local
        .execute(
            "INSERT INTO suppressed_wakes (id,job_id,source_kind,source_ref,fact_kind,content,created_at,updated_at) VALUES ('run-batch:waited-request','job-1','run_batch','waited-request','message','your batch finished',unixepoch(),unixepoch())",
            (),
        )
        .await
        .unwrap();
    drive_resolution(&orch, &orch.db.local, &record, "the waited result", false).await;
    let prompts = owned_prompts(&requests);
    assert_eq!(prompts.len(), 2, "the refused prompt is sent again");
    for prompt in &prompts {
        assert_eq!(prompt.matches("the waited result").count(), 1);
        assert_eq!(prompt.matches("a folded message").count(), 1);
        assert!(
            !prompt.contains("your batch finished"),
            "the batch's own notice repeats the result"
        );
    }
    assert_eq!(
        orch.db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE json_extract(data,'$.queuedMessageId')='q-1'",
                (),
            )
            .await
            .unwrap(),
        Some(1),
        "the refused attempt leaves no second copy in the transcript"
    );
    assert_eq!(
        load_resolution(&orch.db.local, &record.id)
            .await
            .unwrap()
            .unwrap()
            .0,
        "resolved"
    );
    assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
}
async fn refused_results(orch: &Orchestrator) -> Vec<(String, Option<i64>)> {
    orch.db
        .local
        .query_all(
            "SELECT content, delivered_at FROM suppressed_wakes WHERE job_id='job-1' AND source_kind='refused_result'",
            (),
            |row| Ok((row.text(0)?, row.opt_i64(1)?)),
        )
        .await
        .unwrap()
}
async fn successor_state(orch: &Orchestrator, record: &Record) -> (String, Option<String>) {
    orch.db
        .local
        .query_one(
            "SELECT t.state, t.failure_reason FROM agent_waits w JOIN turns t ON t.id=w.successor_turn_id WHERE w.id=?1",
            (record.id.clone(),),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap()
}
async fn open_failures(orch: &Orchestrator) -> i64 {
    orch.db
        .local
        .query_opt_i64(
            "SELECT COUNT(*) FROM operator_notifications n JOIN agent_waits w ON w.successor_turn_id=n.source_id WHERE n.kind='agent_failed' AND n.cause_open=1 AND n.job_id='job-1'",
            (),
        )
        .await
        .unwrap()
        .unwrap()
}
#[tokio::test]
async fn a_resume_refused_every_time_fails_its_turn_and_keeps_the_result_for_the_next() {
    let (orch, record, requests, _) = owned_goal_env().await;
    refuse_owned_turn_starts(
        &orch,
        &record,
        &requests,
        std::iter::repeat_with(turn_start_refusal).take(8).collect(),
    );
    let record = waited_batch(&record);
    park_waited_batch(&orch, &record).await;
    drive_resolution(&orch, &orch.db.local, &record, "the waited result", false).await;

    let (state, reason) = successor_state(&orch, &record).await;
    assert_eq!(state, "failed");
    assert!(reason.unwrap().contains("thread is not ready"));
    assert_eq!(owned_prompts(&requests).len(), 8);
    assert_eq!(active_wait_count(&orch).await, 0);
    assert_eq!(owned_event_data(&orch, "system:error").await.len(), 1);
    assert_eq!(open_failures(&orch).await, 1);
    let kept = refused_results(&orch).await;
    assert_eq!(kept.len(), 1);
    assert!(kept[0].1.is_none());

    cairn_core::internal::runs::batches::detached::sweep_unreported(&orch).await;
    assert_eq!(
        owned_prompts(&requests).len(),
        8,
        "no sweep wakes the job for a result its provider refuses"
    );
    orch.db
        .local
        .execute(
            "UPDATE suppressed_wakes SET created_at=created_at-3*86400 WHERE source_kind='refused_result'",
            (),
        )
        .await
        .unwrap();

    for expected in [1, 0] {
        deliver_owned_attention(&orch, true).await;
        let prompts = owned_prompts(&requests);
        assert_eq!(
            prompts.last().unwrap().matches("the waited result").count(),
            expected
        );
        finish_owned_delivery(&orch).await;
    }
}
#[tokio::test]
async fn a_task_whose_resume_fails_releases_its_caller_and_its_late_turn_is_stopped() {
    for unconfirmed in [false, true] {
        assert_failed_task_resume_releases_its_caller(unconfirmed).await;
    }
}
async fn assert_failed_task_resume_releases_its_caller(unconfirmed: bool) {
    let (orch, record, requests, _) = owned_goal_env().await;
    let snapshot = serde_json::json!({
        "recipe": {"id": "r", "name": "R", "description": null, "trigger": "manual", "edges": [],
            "nodes": [{"id": "child-node", "nodeType": "agent", "name": "Child", "position": {"x": 0.0, "y": 0.0}}]},
        "agents": {}, "skills": {}, "createdAt": 0,
        "triggerContext": {"issueId": "i", "projectId": "p", "triggerType": "manual"},
        "delegatedPackets": [{
            "id": "pkt-1", "parentJobId": "j-parent", "parentTurnId": "anchor",
            "parentToolUseId": "tool-parent", "origin": "task_tool", "title": "Explore",
            "problemStatement": "x", "agentConfigId": "Explore", "ownership": {"cwd": "/tmp"},
            "outputContract": {"schemaType": "return"}, "resultArtifactJobId": "job-1",
            "status": "running", "taskIndex": 0, "createdAt": 0
        }],
    })
    .to_string();
    let db = &orch.db.local;
    db.execute(
        "UPDATE executions SET snapshot=?1 WHERE id='e'",
        (snapshot,),
    )
    .await
    .unwrap();
    db.execute_script(
        "INSERT INTO jobs (id,execution_id,issue_id,project_id,status,created_at,updated_at) VALUES ('j-parent','e','i','p','running',1,1);
         INSERT INTO sessions (id,job_id,status,created_at,updated_at) VALUES ('s-parent','j-parent','open',1,1);
         INSERT INTO turns (id,session_id,job_id,sequence,state,yield_reason,start_reason,created_at,updated_at) VALUES ('anchor','s-parent','j-parent',1,'yielded','dependency_wait','initial',1,1);
         INSERT INTO turns (id,session_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at) VALUES ('succ','s-parent','j-parent',2,'anchor','pending','dependency_unblock',1,1);
         UPDATE jobs SET current_turn_id='succ' WHERE id='j-parent';
         UPDATE jobs SET parent_job_id='j-parent', recipe_node_id='child-node' WHERE id='job-1';",
    )
    .await
    .unwrap();
    let replies = if unconfirmed {
        vec![Err("the reply was lost".into())]
    } else {
        std::iter::repeat_with(turn_start_refusal).take(8).collect()
    };
    refuse_owned_turn_starts(&orch, &record, &requests, replies);
    let record = waited_batch(&record);
    park_waited_batch(&orch, &record).await;
    drive_resolution(&orch, db, &record, "the waited result", false).await;
    assert_eq!(successor_state(&orch, &record).await.0, "failed");
    for _ in 0..500 {
        if turn_state_of(&orch, "succ").await != "pending" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        turn_state_of(&orch, "succ").await,
        "complete",
        "the caller's suspended turn is claimed for its resume"
    );
    if unconfirmed {
        use cairn_session::backends::codex::runtime::{GoalTurnAdmission, GoalTurnFence};
        assert!(matches!(
            admit_late_turn(&orch),
            Ok(Some(GoalTurnAdmission::Deferred {
                fence: GoalTurnFence::JobEnded,
                ..
            }))
        ));
        assert!(interrupted_late_turn(&requests));
    }
}
fn admit_late_turn(
    orch: &Orchestrator,
) -> Result<Option<cairn_session::backends::codex::runtime::GoalTurnAdmission>, String> {
    cairn_core::internal::backends::codex::runtime::admit_native_goal_turn(
        orch,
        &orch.db.local,
        "run-1",
        Some("session-1"),
        "late",
        &orch
            .process_state
            .capture_process_identity("run-1")
            .unwrap(),
    )
}
fn interrupted_late_turn(requests: &OwnedGoalRequests) -> bool {
    requests.lock().unwrap().iter().any(|request| {
        request["method"] == "turn/interrupt" && request["params"]["turnId"] == "late"
    })
}
#[tokio::test]
async fn an_oversized_operator_message_reaches_the_agent_and_does_not_block_the_next() {
    let (orch, record, requests, _) = owned_goal_env().await;
    refuse_owned_turn_starts(&orch, &record, &requests, Vec::new());
    orch.db
        .local
        .execute_script(
            "UPDATE runs SET run_seq=1 WHERE id='run-1';
             UPDATE turns SET state='complete' WHERE id='pred-turn';",
        )
        .await
        .unwrap();
    orch.process_state.transition_to_warm("run-1");
    let long = format!("first words\n{}last words", "his line\n".repeat(150_000));
    for message in [long.as_str(), "an ordinary message"] {
        continue_job_impl(
            cairn_core::execution::jobs::WakeCause::Operator,
            &orch,
            "job-1",
            Some(cairn_core::execution::jobs::ResumeMessage::operator(
                message,
            )),
            None,
            None,
        )
        .unwrap();
        finish_owned_delivery(&orch).await;
    }
    let prompts = owned_prompts(&requests);
    assert_eq!(prompts.len(), 2);
    for expected in [
        "first words",
        "last words",
        "cairn://p/prj/1/1/builder/chat/1/",
    ] {
        assert!(prompts[0].contains(expected), "missing {expected}");
    }
    assert!(prompts[1].contains("an ordinary message"));
    assert!(!prompts[1].contains("his line"));
    let stored = owned_event_data(&orch, "user").await;
    assert!(
        stored.iter().any(|event| event.len() > long.len()),
        "the cited event keeps the whole message"
    );
}
async fn lose_resume_reply() -> (Orchestrator, Record, OwnedGoalRequests, Arc<AtomicBool>) {
    let (orch, record, requests, _) = owned_goal_env().await;
    let late_turn = refuse_owned_turn_starts(
        &orch,
        &record,
        &requests,
        vec![Err("the transport closed after turn/start".into())],
    );
    let record = waited_batch(&record);
    park_waited_batch(&orch, &record).await;
    drive_resolution(&orch, &orch.db.local, &record, "the waited result", false).await;
    assert_eq!(owned_prompts(&requests).len(), 1);
    (orch, record, requests, late_turn)
}
fn send_newer_message(orch: &Orchestrator) {
    use cairn_core::messages::queued::{enqueue, DeliveryUrgency};
    enqueue(
        &orch.db.local,
        "job-1",
        "a newer message",
        DeliveryUrgency::Queue,
    )
    .unwrap();
    let _ = cairn_core::internal::messages::delivery::nudge_job_for_urgency(
        orch,
        "job-1",
        DeliveryUrgency::Queue,
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_whose_reply_is_lost_fails_visibly_and_its_connection_takes_nothing_more() {
    let (orch, record, requests, _) = lose_resume_reply().await;
    let (state, reason) = successor_state(&orch, &record).await;
    assert_eq!(state, "failed");
    assert!(reason.unwrap().contains("delivery unconfirmed"));
    assert_eq!(active_wait_count(&orch).await, 0);
    assert_eq!(open_failures(&orch).await, 1);
    let kept = refused_results(&orch).await;
    assert_eq!(kept.len(), 1);
    assert!(kept[0].0.contains("cairn://p/prj/1/1/builder/calls/7"));
    assert!(
        !kept[0].0.contains("the waited result"),
        "the agent may already have the result"
    );

    send_newer_message(&orch);
    assert_eq!(owned_prompts(&requests).len(), 1);
    assert_eq!(orch.process_state.has_process("run-1"), Some(false));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_turn_is_adopted_whether_it_starts_before_or_after_a_newer_message() {
    for message_first in [false, true] {
        let (orch, record, requests, late_turn) = lose_resume_reply().await;
        late_turn.store(true, Ordering::SeqCst);
        std::thread::scope(|scope| {
            if message_first {
                scope.spawn(|| {
                    std::thread::sleep(Duration::from_millis(100));
                    admit_late_turn(&orch).unwrap();
                });
            } else {
                admit_late_turn(&orch).unwrap();
            }
            send_newer_message(&orch);
        });
        assert_eq!(
            owned_prompts(&requests).len(),
            1,
            "the newer message waits for the late turn (message first: {message_first})"
        );
        assert!(!interrupted_late_turn(&requests));
        assert_eq!(successor_state(&orch, &record).await.0, "failed");
        let current = orch.process_state.get_current_turn_id("run-1").unwrap();
        assert_eq!(turn_state_of(&orch, &current).await, "running");
        let db = &orch.db.local;
        assert_eq!(
            db.query_opt_text(
                "SELECT turn_id FROM events WHERE id='codex-goal-turn:late'",
                ()
            )
            .await
            .unwrap(),
            Some(current)
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM queued_messages WHERE content='a newer message' AND delivered_at IS NULL",
                (),
            )
            .await
            .unwrap(),
            Some(1)
        );

        late_turn.store(false, Ordering::SeqCst);
        finish_owned_delivery(&orch).await;
        send_newer_message(&orch);
        assert_eq!(
            owned_prompts(&requests).len(),
            1,
            "an admitted turn does not say which prompt it answers, so its connection stays closed"
        );
        assert_eq!(orch.process_state.has_process("run-1"), Some(false));
    }
}
async fn await_process_gone(orch: &Orchestrator) {
    for _ in 0..500 {
        if orch.process_state.has_process("run-1") == Some(false) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the unconfirmed process was never replaced");
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_turn_slow_to_announce_itself_is_never_stopped_and_what_waits_goes_after_it() {
    let (orch, _, requests, late_turn) = lose_resume_reply().await;
    late_turn.store(true, Ordering::SeqCst);
    send_newer_message(&orch);
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(!interrupted_late_turn(&requests));
    assert_eq!(owned_prompts(&requests).len(), 1);
    assert_eq!(orch.process_state.has_process("run-1"), Some(true));

    late_turn.store(false, Ordering::SeqCst);
    await_process_gone(&orch).await;
    assert!(!interrupted_late_turn(&requests));
    assert_eq!(owned_prompts(&requests).len(), 1);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_before_a_failed_resume_is_settled_neither_resends_nor_loses_it() {
    let (orch, record, requests, _) = lose_resume_reply().await;
    orch.db
        .local
        .execute_script(
            "UPDATE agent_waits SET state='resolving',resolved_at=NULL WHERE state='resolved';
             UPDATE jobs SET open_cairn_waits=open_cairn_waits+1 WHERE id='job-1';",
        )
        .await
        .unwrap();
    drive_resolution(&orch, &orch.db.local, &record, "the waited result", true).await;
    assert_eq!(owned_prompts(&requests).len(), 1);
    assert_eq!(active_wait_count(&orch).await, 0);
    assert_eq!(refused_results(&orch).await.len(), 1);
    assert_eq!(open_failures(&orch).await, 1);
}
async fn schema_change(orch: &Orchestrator, sql: &'static str) {
    orch.db
        .local
        .exclusive(move |conn| {
            Box::pin(async move {
                conn.execute(sql, ()).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}
async fn notices_writable(orch: &Orchestrator, writable: bool) {
    schema_change(
        orch,
        if writable {
            "DROP TRIGGER unwritable_notice"
        } else {
            "CREATE TRIGGER unwritable_notice BEFORE INSERT ON suppressed_wakes
             WHEN NEW.source_kind='refused_result' BEGIN SELECT RAISE(ABORT, 'unwritable'); END;"
        },
    )
    .await;
}
async fn await_successor_failed(orch: &Orchestrator, record: &Record) {
    for _ in 0..500 {
        if successor_state(orch, record).await.0 == "failed" {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("nothing recorded the lost turn's failure");
}
async fn leave_loss_unrecorded() -> (Orchestrator, Record, OwnedGoalRequests) {
    let (orch, record, requests, _) = owned_goal_env().await;
    refuse_owned_turn_starts(
        &orch,
        &record,
        &requests,
        vec![Err("the transport closed after turn/start".into())],
    );
    let record = waited_batch(&record);
    park_waited_batch(&orch, &record).await;
    notices_writable(&orch, false).await;
    drive_resolution(&orch, &orch.db.local, &record, "the waited result", false).await;
    assert_eq!(
        successor_state(&orch, &record).await.0,
        "running",
        "no failure is recorded without the notice of its result"
    );
    assert_eq!(active_wait_count(&orch).await, 0);

    refuse_owned_turn_starts(&orch, &record, &requests, Vec::new());
    orch.process_state.set_current_turn_id("run-1", None);
    orch.process_state.transition_to_warm("run-1");
    assert!(
        !orch.process_state.input_unconfirmed("run-1"),
        "recovery replaced the connection, and with it any mark on it"
    );
    (orch, record, requests)
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::await_holding_lock,
    reason = "the loss is recorded on its own thread, which has to find the lock held"
)]
async fn a_loss_is_not_recorded_while_a_finalizer_holds_the_launch_lock_or_its_claim() {
    let (orch, record, requests) = leave_loss_unrecorded().await;
    let launch_lock = orch.job_launch_lock("job-1");
    let launch = launch_lock.lock().unwrap();
    notices_writable(&orch, true).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        successor_state(&orch, &record).await.0,
        "running",
        "a finalizer about to claim the run still finds its turn unsettled"
    );
    let settling = orch
        .claim_terminal_completion("run-1", "another-turn")
        .expect("a waiting loss never costs a finalizer its claim");
    drop(launch);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        successor_state(&orch, &record).await.0,
        "running",
        "a loss that was waiting for the lock sees the claim made under it"
    );
    drop(settling);
    await_successor_failed(&orch, &record).await;
    assert_eq!(owned_prompts(&requests).len(), 1);
    assert_eq!(open_failures(&orch).await, 1);
    assert_eq!(refused_results(&orch).await.len(), 1);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_delivery_that_could_not_be_recorded_is_settled_later_without_sending_again() {
    let (orch, record, requests) = leave_loss_unrecorded().await;
    let settling = {
        let launch_lock = orch.job_launch_lock("job-1");
        let _launch = launch_lock.lock().unwrap();
        orch.claim_terminal_completion("run-1", "another-turn")
            .unwrap()
    };
    notices_writable(&orch, true).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        successor_state(&orch, &record).await.0,
        "running",
        "a run that is settling its turn is left to it"
    );
    drop(settling);
    await_successor_failed(&orch, &record).await;
    assert_eq!(owned_prompts(&requests).len(), 1);
    assert_eq!(open_failures(&orch).await, 1);
    let kept = refused_results(&orch).await;
    assert_eq!(kept.len(), 1);
    assert!(kept[0].0.contains("cairn://p/prj/1/1/builder/calls/7"));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_turn_is_adopted_while_the_loss_before_it_is_still_unrecorded() {
    let (orch, record, requests, _) = owned_goal_env().await;
    let late_turn = refuse_owned_turn_starts(
        &orch,
        &record,
        &requests,
        vec![Err("the transport closed after turn/start".into())],
    );
    let record = waited_batch(&record);
    park_waited_batch(&orch, &record).await;
    notices_writable(&orch, false).await;
    drive_resolution(&orch, &orch.db.local, &record, "the waited result", false).await;
    assert_eq!(successor_state(&orch, &record).await.0, "running");
    tokio::time::sleep(Duration::from_millis(100)).await;

    late_turn.store(true, Ordering::SeqCst);
    admit_late_turn(&orch).unwrap();
    let current = orch.process_state.get_current_turn_id("run-1").unwrap();
    let successor = orch
        .db
        .local
        .query_opt_text(
            "SELECT successor_turn_id FROM agent_waits WHERE id=?1",
            (record.id.clone(),),
        )
        .await
        .unwrap();
    assert_eq!(
        Some(&current),
        successor.as_ref(),
        "the start needs no write that the loss is still waiting for"
    );

    notices_writable(&orch, true).await;
    for _ in 0..500 {
        if !refused_results(&orch).await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(refused_results(&orch).await.len(), 1);
    assert_eq!(turn_state_of(&orch, &current).await, "running");
    assert_eq!(open_failures(&orch).await, 0);
    assert!(!interrupted_late_turn(&requests));
    assert_eq!(owned_prompts(&requests).len(), 1);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_loss_recorded_after_another_attempt_took_its_turn_changes_nothing() {
    let (orch, record, requests, _) = owned_goal_env().await;
    refuse_owned_turn_starts(
        &orch,
        &record,
        &requests,
        vec![Err("the transport closed after turn/start".into())],
    );
    let record = waited_batch(&record);
    park_waited_batch(&orch, &record).await;
    notices_writable(&orch, false).await;
    drive_resolution(&orch, &orch.db.local, &record, "the waited result", false).await;
    orch.db
        .local
        .execute_script(
            "INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,created_at,updated_at)
               SELECT 'later-run',project_id,issue_id,job_id,session_id,'live',created_at,updated_at FROM runs WHERE id='run-1';
             UPDATE turns SET run_id='later-run' WHERE id=(SELECT successor_turn_id FROM agent_waits WHERE successor_turn_id IS NOT NULL);",
        )
        .await
        .unwrap();
    notices_writable(&orch, true).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(successor_state(&orch, &record).await.0, "running");
    assert!(refused_results(&orch).await.is_empty());
    assert_eq!(open_failures(&orch).await, 0);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_resume_that_could_not_be_put_back_still_returns_the_message_it_carried() {
    use cairn_core::messages::queued::{enqueue, DeliveryUrgency};
    let (orch, record, requests, _) = owned_goal_env().await;
    refuse_owned_turn_starts(&orch, &record, &requests, vec![turn_start_refusal()]);
    let record = waited_batch(&record);
    park_waited_batch(&orch, &record).await;
    enqueue(
        &orch.db.local,
        "job-1",
        "a folded message",
        DeliveryUrgency::Queue,
    )
    .unwrap();
    schema_change(
        &orch,
        "CREATE TRIGGER unreturnable_claim BEFORE UPDATE ON queued_messages
         WHEN OLD.delivered_at IS NOT NULL AND NEW.delivered_at IS NULL
         BEGIN SELECT RAISE(ABORT, 'unreturnable'); END;",
    )
    .await;
    drive_resolution(&orch, &orch.db.local, &record, "the waited result", false).await;
    assert_eq!(successor_state(&orch, &record).await.0, "running");
    let folded = |requests: &OwnedGoalRequests| {
        owned_prompts(requests)
            .iter()
            .filter(|prompt| {
                prompt.contains("a folded message") && prompt.contains("the waited result")
            })
            .count()
    };
    assert_eq!(folded(&requests), 1);

    schema_change(&orch, "DROP TRIGGER unreturnable_claim").await;
    await_successor_failed(&orch, &record).await;
    for _ in 0..500 {
        if folded(&requests) == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        folded(&requests),
        2,
        "the message starts the next turn, and the kept result goes with it"
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kept_result_whose_next_turn_is_unconfirmed_leaves_its_address_not_its_text() {
    let (orch, record, requests, _) = owned_goal_env().await;
    refuse_owned_turn_starts(
        &orch,
        &record,
        &requests,
        std::iter::repeat_with(turn_start_refusal)
            .take(8)
            .chain([Err("the transport closed after turn/start".into())])
            .collect(),
    );
    let record = waited_batch(&record);
    park_waited_batch(&orch, &record).await;
    drive_resolution(&orch, &orch.db.local, &record, "the waited result", false).await;
    assert!(refused_results(&orch).await[0]
        .0
        .contains("the waited result"));

    orch.db
        .local
        .execute(
            "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,kind,state,created_at,resolved_at,resolution_json)
             SELECT 'joined',job_id,run_id,session_id,predecessor_turn_id,'joined-call',replace(condition_json,'calls/7','calls/8'),kind,'resolved',created_at,1,'the joined result'
               FROM agent_waits WHERE id=?1",
            (record.id.clone(),),
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute_script(
            r#"INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,kind,state,created_at,resolved_at,resolution_json)
                 SELECT 'unnamed',job_id,run_id,session_id,predecessor_turn_id,'unnamed-call','{"kind":"duration"}','duration','resolved',created_at,1,'the unnamed result'
                   FROM agent_waits WHERE id='joined';
               INSERT INTO events(id,run_id,turn_id,sequence,timestamp,event_type,data,created_at)
                 VALUES('unnamed-event','run-1','pred-turn',900,1,'tool_result','{"toolUseId":"unnamed-call"}',1);"#,
        )
        .await
        .unwrap();
    let carried = continue_job_impl(
        cairn_core::execution::jobs::WakeCause::System,
        &orch,
        "job-1",
        Some(cairn_core::execution::jobs::ResumeMessage::operator(
            "operator resume",
        )),
        None,
        None,
    );
    assert!(
        carried.is_err(),
        "the turn that carried it was not confirmed"
    );
    let prompts = owned_prompts(&requests);
    assert_eq!(prompts.len(), 9);
    assert!(prompts[8].contains("the waited result"));
    let reminder = refused_results(&orch).await;
    assert_eq!(reminder.len(), 1);
    assert!(reminder[0].1.is_none(), "the reminder is still owed");
    for address in [
        "cairn://p/prj/1/1/builder/calls/7",
        "cairn://p/prj/1/1/builder/calls/8",
        "cairn://p/prj/1/1/builder/chat/",
    ] {
        assert!(reminder[0].0.contains(address), "missing {address}");
    }
    assert!(!reminder[0].0.contains("the waited result"));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_on_a_connection_another_session_broke_stays_queued() {
    let (orch, record, _, _) = owned_goal_env().await;
    let requests: OwnedGoalRequests = Default::default();
    let client = Arc::new(
        cairn_models::codex::app_server::AppServerClient::for_test_responding(
            |_| Ok(serde_json::json!({"result":{}})),
            requests.clone(),
        ),
    );
    assert!(
        client
            .send_notification("broken", serde_json::json!({}))
            .is_err(),
        "the scripted writer fails a message without a request id"
    );
    let control: Box<dyn cairn_core::internal::agent_process::process::SessionControl> =
        Box::new(cairn_models::session::codex::CodexControl::new(
            client,
            "native-thread".into(),
            "/tmp/project".into(),
            None,
            None,
            None,
            Arc::new(Mutex::new(None)),
        ));
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(control))),
        Some(record.session_id.clone()),
        Some(record.job_id.clone()),
    );
    handle.backend = Some("codex".into());
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-1".into(), handle);
    orch.db
        .local
        .execute_script(
            "UPDATE runs SET run_seq=1 WHERE id='run-1';
             UPDATE turns SET state='complete' WHERE id='pred-turn';",
        )
        .await
        .unwrap();
    orch.process_state.transition_to_warm("run-1");

    send_newer_message(&orch);
    let db = &orch.db.local;
    assert!(owned_prompts(&requests).is_empty());
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM queued_messages WHERE content='a newer message' AND delivered_at IS NULL",
            (),
        )
        .await
        .unwrap(),
        Some(1)
    );
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM turns WHERE state='failed'", ())
            .await
            .unwrap(),
        Some(0),
        "the message was never written, so no turn of this session failed"
    );
}
#[tokio::test]
async fn a_resume_released_from_a_queue_hold_is_retried_only_when_it_was_refused() {
    use cairn_attention::wakes::provider_limits::{active_supply_hold, arm_queue_hold, HoldKind};
    for (replies, sends, state) in [
        (vec![turn_start_refusal()], 2, "running"),
        (vec![Err("the reply was lost".into())], 1, "failed"),
        (
            std::iter::repeat_with(turn_start_refusal)
                .take(20)
                .collect(),
            8,
            "failed",
        ),
    ] {
        let (orch, record, requests, _) = owned_goal_env().await;
        refuse_owned_turn_starts(&orch, &record, &requests, replies);
        let record = waited_batch(&record);
        park_waited_batch(&orch, &record).await;
        let db = &orch.db.local;
        db.execute(
            "UPDATE agent_waits SET state='resolving',resolution_json='the waited result',resolving_at=1,resolution_is_error=0,resume_cause='system' WHERE id=?1",
            (record.id.clone(),),
        )
        .await
        .unwrap();
        arm_queue_hold(
            db,
            "job-1",
            HoldKind::Resume,
            Some(serde_json::json!({"durable_wait": record.id}).to_string()),
            1,
        )
        .await
        .unwrap();
        for _ in 0..12 {
            let Some(hold) = active_supply_hold(db, "job-1").await.unwrap() else {
                break;
            };
            db.execute(
                "UPDATE provider_limit_holds SET state='resolved' WHERE id=?1",
                (hold.id.clone(),),
            )
            .await
            .unwrap();
            let _ = resume_held_wait(&orch, &record.id, &hold.id).await;
        }
        assert_eq!(owned_prompts(&requests).len(), sends);
        assert_eq!(successor_state(&orch, &record).await.0, state);
        assert_eq!(active_wait_count(&orch).await, 0);
        let failed = usize::from(state == "failed");
        assert_eq!(refused_results(&orch).await.len(), failed);
        assert_eq!(open_failures(&orch).await, failed as i64);
        cairn_core::internal::orchestrator::lifecycle::revoke_descendants_for_test(
            &orch,
            db,
            &["job-1".into()],
            cairn_core::transitions::Resolution::Merged,
        )
        .await
        .unwrap();
        assert!(
            refused_results(&orch).await.is_empty(),
            "a kept result goes when its issue is resolved"
        );
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cold_start_that_reached_the_provider_fails_once_and_never_replays_its_hold() {
    use cairn_attention::wakes::provider_limits::{active_supply_hold, arm_queue_hold, HoldKind};
    use cairn_core::internal::backends::start_attempt::{StartAttempt, StartPhase};
    for (input_refused, unreadable, unwritable) in [
        (true, false, false),
        (false, false, false),
        (true, true, false),
        (false, false, true),
    ] {
        let (orch, record, requests, _) = owned_goal_env().await;
        refuse_owned_turn_starts(&orch, &record, &requests, Vec::new());
        let record = waited_batch(&record);
        park_waited_batch(&orch, &record).await;
        drive_resolution(&orch, &orch.db.local, &record, "the waited result", false).await;
        let turn = orch.process_state.get_current_turn_id("run-1").unwrap();
        let db = &orch.db.local;
        cairn_core::internal::orchestrator::lifecycle::release_and_stop_process(&orch, "run-1");
        db.execute(
            "UPDATE turns SET state='pending',end_reason=NULL,run_id='run-1' WHERE id=?1",
            (turn.clone(),),
        )
        .await
        .unwrap();
        arm_queue_hold(
            db,
            "job-1",
            HoldKind::Resume,
            Some(serde_json::json!({"durable_wait": record.id}).to_string()),
            1,
        )
        .await
        .unwrap();
        db.execute("UPDATE provider_limit_holds SET state='resolved'", ())
            .await
            .unwrap();
        if unwritable {
            notices_writable(&orch, false).await;
        }
        if unreadable {
            db.execute("UPDATE agent_waits SET deadline_ms='unreadable'", ())
                .await
                .unwrap();
        }
        cairn_core::execution::jobs::ordinary_admission::terminalize_failed_start(
            &orch,
            "run-1",
            "session-1",
            "job-1",
            &turn,
            "the thread is not ready",
            cairn_core::internal::orchestrator::attention_push::TurnDelivery::Unknown,
            None,
            Some(&StartAttempt {
                phase: StartPhase::InputDelivery,
                handshake_started_at: None,
                handshake_timeout_reaped: None,
                input_refused,
                input_unconfirmed: None,
                login_unavailable: false,
                unavailable_account: None,
            }),
        );
        if unwritable {
            assert_eq!(successor_state(&orch, &record).await.0, "pending");
            notices_writable(&orch, true).await;
            await_successor_failed(&orch, &record).await;
        }
        assert_eq!(successor_state(&orch, &record).await.0, "failed");
        assert!(active_supply_hold(db, "job-1").await.unwrap().is_none());
        let kept = refused_results(&orch).await;
        assert_eq!(kept.len(), 1);
        assert_eq!(
            kept[0].0.contains("the waited result"),
            input_refused && !unreadable
        );
        assert!(
            !unreadable || kept[0].0.contains("cairn://p/prj/1/1/builder/calls/7"),
            "a result nobody could read back is still named"
        );
    }
}
#[test]
fn joined_results_share_one_budget_and_only_the_long_one_is_cut() {
    let long = format!("{}the long end", "line\n".repeat(100_000));
    let calls = vec![
        parked(Condition::Duration, "tool-1", Some("a short result")),
        parked(Condition::Duration, "tool-2", Some(&long)),
    ];
    let prompt = compose_resume_prompt(&calls, &long, "", 10_000);
    assert!(prompt.len() < 10_500, "{}", prompt.len());
    for expected in ["a short result", "the long end", "cairn://result/tool-2"] {
        assert!(prompt.contains(expected), "missing {expected}");
    }
    assert!(!prompt.contains("cairn://result/tool-1"));
}
async fn finish_owned_delivery(orch: &Orchestrator) {
    let turn = orch.process_state.get_current_turn_id("run-1").unwrap();
    orch.db
        .local
        .execute("UPDATE turns SET state='complete' WHERE id=?1", (turn,))
        .await
        .unwrap();
    orch.process_state.transition_to_warm("run-1");
}
async fn deliver_owned_check_push(orch: &Orchestrator) {
    use cairn_core::internal::orchestrator::attention_push::{push, Boundary, Wake};
    let uri = "cairn://p/prj/1/1/builder/checks";
    let check: cairn_core::config::project_settings::CheckCommand =
        serde_yaml::from_str("command: bun run ownership-check\nwhen: review\n").unwrap();
    let name = "ownership-check".to_string();
    let plan = cairn_core::execution::checks_turn_end::WavePlan {
        changed_paths: None,
        base_lint: None,
        capture: None,
        governing_revision: None,
        head: "head".into(),
        base: "base".into(),
        tree_hash: "tree".into(),
        checks: [(name.clone(), check)].into_iter().collect(),
        applicable_names: [name.clone()].into_iter().collect(),
        whole_suite_hashes: Default::default(),
        input_hashes: [(name, "input".to_string())].into_iter().collect(),
        expected_toolchain: String::new(),
        unsupported: Default::default(),
    };
    orch.db
        .local
        .execute(
            "UPDATE jobs SET branch='builder-branch' WHERE id='job-1'",
            (),
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "INSERT INTO turn_end_check_attempts
                   (id,job_id,state,created_at,updated_at,sealed_commit,plan_json)
                 VALUES ('wave-1','job-1','completed',1,1,?1,?2)",
            (
                plan.head.as_str(),
                serde_json::to_string(&plan).unwrap().as_str(),
            ),
        )
        .await
        .unwrap();
    orch.db.local.execute(
            "INSERT INTO check_result_cache(project_id,tree_hash,input_hash,check_name,exit_code,passed,output_tail,duration_ms,ran_at,job_id) VALUES('p','tree','input','ownership-check',1,0,'ownership mismatch',1,1,'job-1')", ()
        ).await.unwrap();
    let (id, _) = push(
        &orch.db.local,
        "job-1",
        uri,
        Wake::Wake,
        Boundary::Turn,
        &format!("turn-checks:{uri}"),
    )
    .await
    .unwrap();
    continue_job_impl(
        cairn_core::execution::jobs::WakeCause::System,
        orch,
        "job-1",
        None,
        None,
        Some(ResumeContext {
            suppress_user_event: true,
            ..Default::default()
        }),
    )
    .unwrap();
    let delivered = orch
        .db
        .local
        .query_one(
            "SELECT delivered_event_id IS NOT NULL FROM attention_pushes WHERE id=?1",
            (id,),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(
        delivered, 1,
        "the real check push must reach the resumed turn"
    );
}
async fn assert_owned_sibling_completion_order(b_first: bool) {
    let (orch, a, requests, goal_status) = owned_goal_env().await;
    let b = Record {
        id: cairn_common::ids::mint_child(&a.run_id),
        tool_use_id: "tool-2".into(),
        ..a.clone()
    };
    assert_ne!(a.id, b.id);
    assert_eq!(a.turn_id, b.turn_id);
    assert!(
        suspend(&orch, &orch.db.local, &a)
            .await
            .unwrap()
            .parked()
            .await
    );
    assert!(
        suspend(&orch, &orch.db.local, &b)
            .await
            .unwrap()
            .parked()
            .await
    );
    let (first, first_result, last, last_result) = if b_first {
        (&b, "B sibling result", &a, "A sibling result")
    } else {
        (&a, "A sibling result", &b, "B sibling result")
    };
    resolve(&orch, &orch.db.local, first, first_result, false)
        .await
        .unwrap();
    assert_eq!(
        owned_active_requests(&requests),
        0,
        "a pending sibling still owns the pause"
    );
    assert_eq!(*goal_status.lock().unwrap(), "paused");
    assert!(
        owned_prompts(&requests).is_empty(),
        "no continuation before every sibling resolves"
    );
    assert_eq!(tool_results(&orch).await.len(), 1);
    assert_eq!(
        load_resolution(&orch.db.local, &last.id)
            .await
            .unwrap()
            .unwrap()
            .0,
        "pending"
    );

    resolve(&orch, &orch.db.local, last, last_result, false)
        .await
        .unwrap();
    assert_eq!(
        owned_active_requests(&requests),
        1,
        "the last sibling must release the cohort's live owner"
    );
    assert_eq!(*goal_status.lock().unwrap(), "active");
    {
        let sent = requests.lock().unwrap();
        let active = sent
            .iter()
            .position(|r| r["method"] == "thread/goal/set" && r["params"]["status"] == "active")
            .unwrap();
        let delivery = sent
            .iter()
            .position(|r| r["method"] == "turn/start")
            .unwrap();
        assert!(
            delivery < active,
            "sibling cohort reactivation must follow its delivery's turn/start"
        );
    }
    let prompts = owned_prompts(&requests);
    assert_eq!(prompts.len(), 1);
    for expected in ["A sibling result", "B sibling result", "tool-1", "tool-2"] {
        assert!(
            prompts[0].contains(expected),
            "missing {expected}: {}",
            prompts[0]
        );
    }
    let results = tool_results(&orch).await;
    assert_eq!(results.len(), 2);
    assert!(results
        .iter()
        .any(|(_, result)| result.contains("tool-1") && result.contains("A sibling result")));
    assert!(results
        .iter()
        .any(|(_, result)| result.contains("tool-2") && result.contains("B sibling result")));
    assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
}
#[tokio::test]
async fn owned_sibling_b_then_a_resolves_after_the_last_result() {
    assert_owned_sibling_completion_order(true).await;
}
#[tokio::test]
async fn owned_park_after_operator_stop_stays_off() {
    let (orch, mut record, requests, goal_status) = owned_goal_env().await;
    cairn_core::internal::orchestrator::lifecycle::operator_stop_run(
        &orch,
        &record.run_id,
        cairn_core::internal::orchestrator::lifecycle::StopOrigin::StopButton,
    )
    .unwrap();
    deliver_owned_attention(&orch, false).await;
    let next_turn = orch
        .process_state
        .get_current_turn_id(&record.run_id)
        .unwrap();
    assert_ne!(next_turn, record.turn_id);
    record.turn_id = next_turn;
    assert_eq!(*goal_status.lock().unwrap(), "paused");
    assert_eq!(owned_active_requests(&requests), 0);
    let earlier_deliveries = owned_prompts(&requests).len();
    assert!(
        suspend(&orch, &orch.db.local, &record)
            .await
            .unwrap()
            .parked()
            .await
    );
    assert_eq!(owned_active_requests(&requests), 0);
    resolve(
        &orch,
        &orch.db.local,
        &record,
        "result under pre-existing hold",
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        owned_active_requests(&requests),
        0,
        "a wait resolution must not turn the operator's goal back on"
    );
    assert_eq!(*goal_status.lock().unwrap(), "paused");
    let prompts = owned_prompts(&requests);
    assert_eq!(prompts.len(), earlier_deliveries + 1);
    let delivered = prompts.last().unwrap();
    assert!(delivered.contains("result under pre-existing hold"));
    assert_eq!(tool_results(&orch).await.len(), 1);
    assert!(owned_event_data(&orch, "system:codex_goal_reactivated")
        .await
        .is_empty());
    assert_eq!(
        cairn_core::execution::jobs::goal_intent_for_job(&orch, &record.job_id).unwrap(),
        cairn_core::execution::jobs::GoalIntent::Off
    );
}
#[tokio::test]
async fn owned_park_after_claimless_provider_pause_acquires_and_releases_ownership() {
    let (orch, record, requests, goal_status) = owned_goal_env().await;
    *goal_status.lock().unwrap() = "paused".into();
    assert!(
        suspend(&orch, &orch.db.local, &record)
            .await
            .unwrap()
            .parked()
            .await
    );
    let control = orch
        .process_state
        .processes
        .lock()
        .unwrap()
        .get(&record.run_id)
        .unwrap()
        .goal_control();
    assert_eq!(
        control
            .with_control(|_, claim| Ok(claim.inspect()))
            .unwrap(),
        Some(
            cairn_core::internal::agent_process::process::GoalPause::Owned(
                cairn_core::internal::agent_process::process::GoalPauseOwner::DurableWait {
                    wait_id: record.id.clone()
                }
            )
        )
    );
    assert_eq!(owned_active_requests(&requests), 0);
    resolve(&orch, &orch.db.local, &record, "owned result", false)
        .await
        .unwrap();
    assert_eq!(owned_active_requests(&requests), 1);
    assert_eq!(*goal_status.lock().unwrap(), "active");
    let prompts = owned_prompts(&requests);
    assert_eq!(prompts.len(), 1);
    assert!(prompts[0].contains("owned result"));
    assert!(
        prompts[0].starts_with(cairn_models::interface::session::RELAYED_LABEL),
        "a wait's result is never the operator's words: {}",
        prompts[0]
    );
    let events = owned_event_data(&orch, "system:codex_goal_reactivated").await;
    assert_eq!(events.len(), 1);
    assert!(events[0].contains("durable_wait"));
    assert_eq!(
        control
            .with_control(|_, claim| Ok(claim.inspect()))
            .unwrap(),
        None
    );
}
#[tokio::test]
async fn owned_check_push_after_resolution_has_no_stale_pause() {
    let (orch, record, requests, goal_status) = owned_goal_env().await;
    assert!(
        suspend(&orch, &orch.db.local, &record)
            .await
            .unwrap()
            .parked()
            .await
    );
    resolve(&orch, &orch.db.local, &record, "batch timed out", false)
        .await
        .unwrap();
    assert_eq!(
        owned_active_requests(&requests),
        1,
        "resolution, not check attention, owns reactivation"
    );
    finish_owned_delivery(&orch).await;
    deliver_owned_check_push(&orch).await;
    let prompts = owned_prompts(&requests);
    assert_eq!(prompts.len(), 2);
    assert!(prompts[1].contains("ownership-check"), "{}", prompts[1]);
    assert_eq!(owned_active_requests(&requests), 1);
    assert_eq!(*goal_status.lock().unwrap(), "active");
}
#[tokio::test]
async fn owned_check_push_midpark_preserves_the_wait_and_arrives_as_written() {
    let (orch, record, requests, goal_status) = owned_goal_env().await;
    assert!(
        suspend(&orch, &orch.db.local, &record)
            .await
            .unwrap()
            .parked()
            .await
    );
    deliver_owned_check_push(&orch).await;
    assert_eq!(
        load_resolution(&orch.db.local, &record.id)
            .await
            .unwrap()
            .unwrap()
            .0,
        "pending"
    );
    assert_eq!(owned_active_requests(&requests), 0);
    let prompts = owned_prompts(&requests);
    assert_eq!(prompts.len(), 1);
    assert!(prompts[0].contains("ownership-check"));
    assert_eq!(*goal_status.lock().unwrap(), "paused");
}
async fn deliver_owned_attention(orch: &Orchestrator, operator: bool) {
    continue_job_impl(
        cairn_core::execution::jobs::WakeCause::System,
        orch,
        "job-1",
        Some(cairn_core::execution::jobs::ResumeMessage::operator(
            if operator {
                "operator resume"
            } else {
                "peer direct message"
            },
        )),
        None,
        Some(ResumeContext {
            suppress_user_event: !operator,
            goal_reactivation: operator.then(|| {
                cairn_core::execution::jobs::GoalReactivation::operator_message("operator-message")
            }),
            ..Default::default()
        }),
    )
    .unwrap();
}
async fn owned_event_data(orch: &Orchestrator, event_type: &str) -> Vec<String> {
    let event_type = event_type.to_string();
    orch.db.local.read(|conn| { let event_type = event_type.clone(); Box::pin(async move {
            let mut rows = conn.query("SELECT data FROM events WHERE run_id='run-1' AND event_type=?1 ORDER BY sequence", (event_type,)).await?;
            let mut result = Vec::new();
            while let Some(row) = rows.next().await? { result.push(row.text(0)?); }
            Ok(result)
        }) }).await.unwrap()
}
#[tokio::test]
async fn only_the_toggle_lifts_an_operator_stop() {
    let (orch, record, requests, goal_status) = owned_goal_env().await;
    assert!(
        suspend(&orch, &orch.db.local, &record)
            .await
            .unwrap()
            .parked()
            .await
    );
    let (entered, release) = hold_owned_continuation(&record);
    let resolving = resolve(&orch, &orch.db.local, &record, "real timeout result", false);
    let stopping = async {
        entered.await.unwrap();
        cairn_core::internal::orchestrator::lifecycle::operator_stop_run(
            &orch,
            &record.run_id,
            cairn_core::internal::orchestrator::lifecycle::StopOrigin::StopButton,
        )
        .unwrap();
        release.send(()).unwrap();
    };
    let (resolved, ()) = tokio::join!(resolving, stopping);
    resolved.unwrap();
    assert_eq!(owned_active_requests(&requests), 0);
    assert!(owned_prompts(&requests)[0].contains("real timeout result"));
    assert_eq!(tool_results(&orch).await.len(), 1);
    finish_owned_delivery(&orch).await;
    deliver_owned_attention(&orch, false).await;
    assert_eq!(owned_active_requests(&requests), 0);
    finish_owned_delivery(&orch).await;
    deliver_owned_attention(&orch, true).await;
    assert_eq!(
        owned_active_requests(&requests),
        0,
        "an operator message runs its turn without turning the goal on"
    );
    let prompts = owned_prompts(&requests);
    assert_eq!(prompts.len(), 3);
    assert_eq!(*goal_status.lock().unwrap(), "paused");
    assert_eq!(
        cairn_core::execution::jobs::goal_intent_for_job(&orch, &record.job_id).unwrap(),
        cairn_core::execution::jobs::GoalIntent::Off
    );

    let state = cairn_core::execution::jobs::set_job_goal_intent(
        &orch,
        &record.job_id,
        cairn_core::execution::jobs::GoalIntent::On,
    )
    .unwrap();
    assert_eq!(state.intent, cairn_core::execution::jobs::GoalIntent::On);
    assert_eq!(owned_active_requests(&requests), 1);
    assert_eq!(*goal_status.lock().unwrap(), "active");
}
#[tokio::test]
async fn owned_complete_remains_terminal_across_resolution_peer_and_operator() {
    let (orch, record, requests, goal_status) = owned_goal_env().await;
    assert!(
        suspend(&orch, &orch.db.local, &record)
            .await
            .unwrap()
            .parked()
            .await
    );
    *goal_status.lock().unwrap() = "complete".into();
    resolve(&orch, &orch.db.local, &record, "completed batch", false)
        .await
        .unwrap();
    finish_owned_delivery(&orch).await;
    deliver_owned_attention(&orch, false).await;
    finish_owned_delivery(&orch).await;
    deliver_owned_attention(&orch, true).await;
    assert_eq!(owned_active_requests(&requests), 0);
    let prompts = owned_prompts(&requests);
    assert_eq!(prompts.len(), 3);
    assert_eq!(tool_results(&orch).await.len(), 1);
    assert!(owned_event_data(&orch, "system:codex_goal_reactivated")
        .await
        .is_empty());
    assert_eq!(*goal_status.lock().unwrap(), "complete");
}
#[tokio::test]
async fn owned_stale_inflight_wait_cannot_lift_newer_wait() {
    let (orch, a, requests, goal_status) = owned_goal_env().await;
    assert!(
        suspend(&orch, &orch.db.local, &a)
            .await
            .unwrap()
            .parked()
            .await
    );
    let b = Record {
        id: cairn_common::ids::mint_child(&a.run_id),
        turn_id: cairn_common::ids::mint_child(&a.session_id),
        tool_use_id: "tool-2".into(),
        ..a.clone()
    };
    assert_ne!(a.id, b.id);
    let (entered, release) = hold_owned_continuation(&a);
    let resolving = resolve(&orch, &orch.db.local, &a, "A result", false);
    let newer_park = async {
        entered.await.unwrap();
        orch.db.local.execute(
                "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES(?1,'session-1','run-1','job-1',(SELECT MAX(sequence)+1 FROM turns WHERE session_id='session-1'),'running','follow_up',1,1)",
                (b.turn_id.clone(),),
            ).await.unwrap();
        orch.process_state
            .set_current_turn_id(&b.run_id, Some(&b.turn_id));
        assert!(
            suspend(&orch, &orch.db.local, &b)
                .await
                .unwrap()
                .parked()
                .await
        );
        release.send(()).unwrap();
    };
    let (resolved, ()) = tokio::join!(resolving, newer_park);
    resolved.unwrap();
    assert_eq!(
        owned_active_requests(&requests),
        0,
        "A must not consume B's pause"
    );
    let prompts = owned_prompts(&requests);
    assert_eq!(prompts.len(), 1);
    assert!(prompts[0].contains("A result"));
    assert_eq!(tool_results(&orch).await.len(), 1);
    assert_eq!(
        load_resolution(&orch.db.local, &b.id)
            .await
            .unwrap()
            .unwrap()
            .0,
        "pending"
    );
    finish_owned_delivery(&orch).await;
    resolve(&orch, &orch.db.local, &b, "B result", false)
        .await
        .unwrap();
    assert_eq!(owned_active_requests(&requests), 1);
    assert_eq!(tool_results(&orch).await.len(), 2);
    let prompts = owned_prompts(&requests);
    assert_eq!(prompts.len(), 2);
    assert!(prompts[1].contains("B result"));
    assert_eq!(*goal_status.lock().unwrap(), "active");
}
#[tokio::test]
async fn run_batch_park_owns_native_goal_before_handoff_and_resumes_original_call() {
    let (orch, record, _) = durable_env().await;
    let record = run_batch_record(&record, false);
    let (stdin, requests, _) =
        scripted_durable_wait_stdin_for_test("native-thread", "provider-predecessor");
    let child = Arc::new(std::sync::Mutex::new(None));
    let stdin = Arc::new(std::sync::Mutex::new(Some(stdin)));
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::new(
        child,
        stdin,
        Some("session-1".to_string()),
        Some("job-1".to_string()),
    );
    handle.backend = Some("codex".to_string());
    handle.begin_turn("pred-turn");
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-1".to_string(), handle);

    let handoff = suspend(&orch, &orch.db.local, &record).await.unwrap();
    {
        let sent = requests.lock().unwrap();
        assert_eq!(
            sent.len(),
            2,
            "pause is acknowledged before handoff returns"
        );
        assert_eq!(sent[0]["method"], "thread/goal/get");
        assert_eq!(sent[1]["method"], "thread/goal/set");
        assert_eq!(sent[1]["params"]["status"], "paused");
    }
    assert_eq!(wait_state(&orch).await, "pending");
    assert_eq!(turn_state_of(&orch, "pred-turn").await, "yielded");
    assert!(matches!(
        cairn_core::execution::jobs::admit_codex_goal_turn(
            &orch,
            orch.db.local.clone(),
            "run-1",
            "session-1",
            "job-1",
            "provider-raced-goal",
            Some("pred-turn"),
        )
        .unwrap(),
        cairn_core::execution::jobs::CodexGoalTurnAdmission::Deferred { .. }
    ));
    assert_eq!(
        orch.db
            .local
            .query_one(
                "SELECT COUNT(*) FROM turns WHERE job_id='job-1'",
                (),
                |row| { row.i64(0) }
            )
            .await
            .unwrap(),
        1,
        "a raced provider goal must not mint a Cairn successor"
    );

    assert!(handoff.parked().await);
    {
        let sent = requests.lock().unwrap();
        assert_eq!(sent.len(), 5);
        assert_eq!(sent[2]["method"], "thread/goal/get");
        assert_eq!(sent[3]["method"], "thread/goal/set");
        assert_eq!(sent[3]["params"]["status"], "paused");
        assert_eq!(sent[4]["method"], "turn/interrupt");
        assert!(sent.iter().all(|request| request["method"] != "turn/start"));
    }

    resolve(&orch, &orch.db.local, &record, ELAPSED, false)
        .await
        .unwrap();
    let results = tool_results(&orch).await;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0.as_deref(), Some("pred-turn"));
    assert!(results[0].1.contains("tool-1"));
    assert!(results[0].1.contains("elapsed"));
    let successors = wait_resolved_turns(&orch).await;
    assert_eq!(successors.len(), 1);
    assert_eq!(successors[0].1, "running");
    assert_eq!(
        orch.db
            .local
            .query_one(
                "SELECT successor_turn_id FROM agent_waits WHERE id='wait-1'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap(),
        successors[0].0,
        "the resolver owns the WaitResolved successor"
    );
}
#[tokio::test]
async fn duplicate_answer_and_poll_wakes_emit_one_update_result_and_successor() {
    let (orch, mut record, _) = durable_env().await;
    register_warm(&orch);
    let gateway = Arc::new(FakeMcpGateway::default());
    gateway
        .task_outcomes
        .lock()
        .unwrap()
        .push_back(Ok(McpTaskOutcome::Complete(McpToolCallResult::from_text(
            "race complete",
        ))));
    assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());
    let mut state = mcp_state();
    mcp_continuation::set_task(
        &mut state,
        "task-race".into(),
        1,
        chrono::Utc::now().timestamp_millis() - 1_000,
        Some(30_000),
    );
    state.pending_input_requests = Some(serde_json::json!([{"id":"choice"}]));
    state.task_input_pending = true;
    record.condition = Condition::McpContinuation { state };
    record.deadline = None;
    insert(&orch.db.local, &record).await.unwrap();
    leave_prompt_pending_after_host_loss(&orch, &record).await;
    answer_latest_prompt(&orch, serde_json::json!({"choice":"a"})).await;

    tokio::join!(reconcile(&orch), reconcile(&orch));
    wait_for_reconciled_resolution(&orch).await;

    let (update_count, updated_task) = {
        let updates = gateway.updates.lock().unwrap();
        (updates.len(), updates[0].0.clone())
    };
    assert_eq!(update_count, 1);
    assert_eq!(updated_task, "task-race");
    assert_eq!(
        gateway.task_polls.lock().unwrap().as_slice(),
        &["task-race"]
    );
    assert_eq!(tool_result_count(&orch).await, 1);
    assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
}
const FIRST_SHOT: &[u8] = b"\x89PNG\r\n\x1a\nfirst";
const SECOND_SHOT: &[u8] = b"\x89PNG\r\n\x1a\nsecond";
fn encoded(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}
fn screenshots_and_a_link() -> McpToolCallResult {
    use cairn_common::read::ImageBlock;
    let text = "voilà\n[linked resource] res://report\ndone";
    McpToolCallResult {
        text: text.into(),
        images: vec![
            ImageBlock::inline("image/png", encoded(FIRST_SHOT)).placed_at("voilà\n".len()),
            ImageBlock::inline("image/png", encoded(SECOND_SHOT))
                .placed_at(text.find("done").unwrap()),
        ],
        links: vec![McpResourceDef {
            uri: "res://report".into(),
            ..McpResourceDef::default()
        }],
    }
}
fn completing_task(orch: &Orchestrator, result: McpToolCallResult) -> Arc<FakeMcpGateway> {
    let gateway = Arc::new(FakeMcpGateway::default());
    gateway
        .task_outcomes
        .lock()
        .unwrap()
        .push_back(Ok(McpTaskOutcome::Complete(result)));
    assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());
    gateway
}
fn polling_condition() -> Condition {
    let mut state = mcp_state();
    mcp_continuation::set_task(
        &mut state,
        "task-1".into(),
        1,
        chrono::Utc::now().timestamp_millis() - 1_000,
        Some(30_000),
    );
    Condition::McpContinuation { state }
}
async fn stored_answer(orch: &Orchestrator, tool_use_id: &str) -> String {
    tool_results(orch)
        .await
        .iter()
        .map(|(_, data)| serde_json::from_str::<serde_json::Value>(data).unwrap())
        .find(|event| event["toolUseId"] == tool_use_id)
        .expect("the call was answered")["toolResult"]
        .as_str()
        .unwrap()
        .to_string()
}
fn assert_screenshots_and_link_in_order(answer: &str) {
    let uris: Vec<String> = cairn_uri::scan_markdown_stored_images(answer)
        .into_iter()
        .map(|found| found.uri)
        .collect();
    let [first, second] = uris.as_slice() else {
        panic!("two citations: {answer}");
    };
    assert_eq!(
            answer,
            format!(
                "voilà\n![image]({first})\n[linked resource] res://report\n![image]({second})\ndone\n\n\
                 Linked resources (references only — nothing was fetched):\n  \
                 - read: cairn://mcp/fake/res://report"
            )
        );
}
fn sent_images(requests: &OwnedGoalRequests) -> Vec<String> {
    let requests = requests.lock().unwrap();
    let turn = requests
        .iter()
        .find(|request| request["method"] == "turn/start")
        .expect("the call resumed");
    turn["params"]["input"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|part| part["type"] == "image")
        .map(|part| {
            let url = part["url"].as_str().unwrap();
            url.split_once(',').unwrap().1.to_string()
        })
        .collect()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_continuation_delivers_its_screenshots_and_links_in_order() {
    let (orch, base, requests, _) = owned_goal_env().await;
    let gateway = completing_task(&orch, screenshots_and_a_link());
    let record = Record {
        condition: polling_condition(),
        ..base
    };
    assert!(
        suspend(&orch, &orch.db.local, &record)
            .await
            .unwrap()
            .parked()
            .await
    );
    let db = orch.db.local.clone();

    let before_restart = drive_mcp_until_terminal(orch.clone(), db.clone(), record.clone()).await;
    assert_screenshots_and_link_in_order(
        &mcp_continuation::completed_text(&before_restart).unwrap(),
    );
    let result = drive_mcp_until_terminal(orch.clone(), db.clone(), record.clone()).await;
    assert_eq!(
        gateway.task_polls.lock().unwrap().len(),
        1,
        "a persisted completion is not fetched again"
    );
    for shot in [FIRST_SHOT, SECOND_SHOT] {
        assert!(!result.contains(&encoded(shot)), "{result}");
    }

    resolve(&orch, &db, &record, &result, false).await.unwrap();
    let answer = stored_answer(&orch, "tool-1").await;
    assert_screenshots_and_link_in_order(&answer);
    let prompts = owned_prompts(&requests);
    assert_eq!(prompts.len(), 1);
    assert!(prompts[0].ends_with(&answer), "{}", prompts[0]);
    assert_eq!(
        sent_images(&requests),
        [encoded(FIRST_SHOT), encoded(SECOND_SHOT)]
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sibling_that_answers_last_carries_the_continuations_screenshots() {
    let (orch, base, requests, _) = owned_goal_env().await;
    completing_task(&orch, screenshots_and_a_link());
    let mcp = Record {
        condition: polling_condition(),
        ..base.clone()
    };
    let timer = Record {
        id: cairn_common::ids::mint_child(&base.run_id),
        tool_use_id: "tool-2".into(),
        condition: Condition::Duration,
        ..base
    };
    let db = orch.db.local.clone();
    for record in [&mcp, &timer] {
        assert!(suspend(&orch, &db, record).await.unwrap().parked().await);
    }
    let result = drive_mcp_until_terminal(orch.clone(), db.clone(), mcp.clone()).await;
    resolve(&orch, &db, &mcp, &result, false).await.unwrap();
    assert!(owned_prompts(&requests).is_empty());
    resolve(&orch, &db, &timer, ELAPSED, false).await.unwrap();

    let prompts = owned_prompts(&requests);
    assert_eq!(prompts.len(), 1);
    let answer = stored_answer(&orch, "tool-1").await;
    assert!(prompts[0].contains(&answer), "{}", prompts[0]);
    assert!(prompts[0].contains(ELAPSED), "{}", prompts[0]);
    assert_eq!(
        sent_images(&requests),
        [encoded(FIRST_SHOT), encoded(SECOND_SHOT)]
    );
}
#[tokio::test]
async fn a_continuation_names_an_image_it_could_not_store() {
    let (orch, mut record, _) = durable_env().await;
    completing_task(
        &orch,
        McpToolCallResult {
            text: "the rest".into(),
            images: vec![cairn_common::read::ImageBlock::inline("image/png", "%%%")],
            links: Vec::new(),
        },
    );
    record.condition = polling_condition();
    insert(&orch.db.local, &record).await.unwrap();
    let db = orch.db.local.clone();
    let result = drive_mcp_until_terminal(orch, db, record).await;
    let text = mcp_continuation::completed_text(&result).unwrap();
    assert!(
        text.starts_with("the rest\n[image not stored: malformed base64"),
        "{text}"
    );
}
#[tokio::test]
async fn one_shot_drive_returns_while_prompt_or_future_poll_is_pending() {
    let (orch, mut record, _) = durable_env().await;
    let gateway = Arc::new(FakeMcpGateway::default());
    assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());
    let mut prompt_state = mcp_state();
    prompt_state.pending_input_requests = Some(serde_json::json!([{"id":"approval"}]));
    record.condition = Condition::McpContinuation {
        state: prompt_state,
    };
    insert(&orch.db.local, &record).await.unwrap();

    assert_eq!(
        mcp_continuation::drive(orch.clone(), orch.db.local.clone(), record.clone()).await,
        mcp_continuation::DriveOutcome::Pending
    );
    assert_eq!(
        mcp_continuation::drive(orch.clone(), orch.db.local.clone(), record.clone()).await,
        mcp_continuation::DriveOutcome::Pending
    );

    let mut future = mcp_state();
    mcp_continuation::set_task(
        &mut future,
        "future-task".into(),
        60_000,
        chrono::Utc::now().timestamp_millis(),
        Some(120_000),
    );
    mcp_continuation::store(&orch.db.local, &record.id, &future)
        .await
        .unwrap();
    assert_eq!(
        mcp_continuation::drive(orch.clone(), orch.db.local.clone(), record).await,
        mcp_continuation::DriveOutcome::Pending
    );
    assert!(gateway.task_polls.lock().unwrap().is_empty());
}
#[tokio::test]
async fn mcp_input_prompt_consumes_one_answer_and_completes_the_original_call_once() {
    let (orch, mut record, _) = durable_env().await;
    register_warm(&orch);
    let gateway = Arc::new(FakeMcpGateway::default());
    gateway
        .call_outcomes
        .lock()
        .unwrap()
        .push_back(McpCallOutcome::Complete(McpToolCallResult::from_text(
            "finished",
        )));
    assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());
    let mut state = mcp_state();
    state.pending_input_requests = Some(serde_json::json!([{"id":"approval"}]));
    state.request_state = Some("round-1".into());
    record.condition = Condition::McpContinuation { state };
    record.deadline = None;
    insert(&orch.db.local, &record).await.unwrap();

    let driver = cairn_common::task::spawn(drive_mcp_until_terminal(
        orch.clone(),
        orch.db.local.clone(),
        record.clone(),
    ));
    let prompt_id = answer_latest_prompt(&orch, serde_json::json!({"approval":true})).await;
    let result = driver.await.unwrap();
    assert!(result.contains("finished"), "{result}");
    let prompt = orch
        .db
        .local
        .query_one(
            "SELECT mcp_wait_id,turn_id FROM prompts WHERE id=?1",
            (prompt_id,),
            |r| Ok((r.text(0)?, r.opt_text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        prompt,
        ("wait-1".into(), None),
        "prompt must be visibly owned by the MCP wait, not an independent turn"
    );
    assert_eq!(
        gateway.calls.lock().unwrap()[0].0,
        Some(serde_json::json!({"approval":true}))
    );

    resolve(&orch, &orch.db.local, &record, &result, false)
        .await
        .unwrap();
    assert_eq!(tool_result_count(&orch).await, 1);
    let correlation = orch.db.local.query_one("SELECT run_id,json_extract(data,'$.toolUseId') FROM events WHERE event_type='tool_result'", (), |r| Ok((r.text(0)?, r.text(1)?))).await.unwrap();
    assert_eq!(correlation, ("run-1".into(), "tool-1".into()));
}
#[tokio::test]
async fn persisted_continue_tool_replays_same_operation_after_dispatch_crash() {
    use mcp_continuation::{load, PendingOperation};
    let (orch, mut record, _) = durable_env().await;
    let gateway = Arc::new(FakeMcpGateway::default());
    gateway
        .fail_call_after_dispatch
        .store(true, Ordering::SeqCst);
    gateway
        .call_outcomes
        .lock()
        .unwrap()
        .push_back(McpCallOutcome::Complete(McpToolCallResult::from_text(
            "replayed",
        )));
    assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());
    let mut state = mcp_state();
    state.pending_operation = Some(PendingOperation::ContinueTool {
        operation_id: "stable-continue".into(),
        input_responses: serde_json::json!({"approval": true}),
        request_state: Some("round-1".into()),
    });
    record.condition = Condition::McpContinuation { state };
    insert(&orch.db.local, &record).await.unwrap();

    let first = drive_mcp_until_terminal(orch.clone(), orch.db.local.clone(), record.clone()).await;
    assert!(first.contains("injected crash"), "{first}");
    assert!(load(&orch.db.local, &record.id)
        .await
        .unwrap()
        .unwrap()
        .pending_operation
        .is_some());
    let db = orch.db.local.clone();
    let second = drive_mcp_until_terminal(orch, db, record).await;
    assert!(second.contains("replayed"), "{second}");
    let calls = gateway.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].2.as_deref(), Some("stable-continue"));
    assert_eq!(calls[1].2, calls[0].2);
}
#[tokio::test]
async fn persisted_update_task_replays_same_operation_after_dispatch_crash() {
    use mcp_continuation::{load, PendingOperation};
    let (orch, mut record, _) = durable_env().await;
    let gateway = Arc::new(FakeMcpGateway::default());
    gateway
        .fail_update_after_dispatch
        .store(true, Ordering::SeqCst);
    gateway
        .task_outcomes
        .lock()
        .unwrap()
        .push_back(Ok(McpTaskOutcome::Complete(McpToolCallResult::from_text(
            "task replayed",
        ))));
    assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());
    let mut state = mcp_state();
    mcp_continuation::set_task(
        &mut state,
        "task-1".into(),
        1,
        chrono::Utc::now().timestamp_millis() - 100,
        Some(30_000),
    );
    state.task_input_pending = true;
    state.pending_operation = Some(PendingOperation::UpdateTask {
        operation_id: "stable-update".into(),
        task_id: "task-1".into(),
        input_responses: serde_json::json!({"choice": "a"}),
    });
    record.condition = Condition::McpContinuation { state };
    insert(&orch.db.local, &record).await.unwrap();

    let first = drive_mcp_until_terminal(orch.clone(), orch.db.local.clone(), record.clone()).await;
    assert!(first.contains("injected crash"), "{first}");
    assert!(load(&orch.db.local, &record.id)
        .await
        .unwrap()
        .unwrap()
        .pending_operation
        .is_some());
    let db = orch.db.local.clone();
    let second = drive_mcp_until_terminal(orch, db, record).await;
    assert!(second.contains("task replayed"), "{second}");
    let updates = gateway.updates.lock().unwrap();
    assert_eq!(updates.len(), 2);
    assert_eq!(updates[0].2.as_deref(), Some("stable-update"));
    assert_eq!(updates[1].2, updates[0].2);
}
#[tokio::test]
#[allow(clippy::single_element_loop)]
async fn mcp_task_failed_cancelled_lost_and_ttl_are_terminal_errors() {
    for (outcome, expected) in [(Some(Err("task was lost".into())), "task was lost")] {
        let (orch, mut record, _) = durable_env().await;
        let gateway = Arc::new(FakeMcpGateway::default());
        if let Some(outcome) = outcome {
            gateway.task_outcomes.lock().unwrap().push_back(outcome);
        }
        assert!(orch.set_mcp_gateway(gateway).is_ok());
        let mut state = mcp_state();
        mcp_continuation::set_task(
            &mut state,
            "task-1".into(),
            1,
            chrono::Utc::now().timestamp_millis() - 100,
            Some(30_000),
        );
        if expected.contains("TTL") {
            state.deadline_ms = Some(chrono::Utc::now().timestamp_millis() - 1);
        }
        record.condition = Condition::McpContinuation { state };
        record.deadline = None;
        insert(&orch.db.local, &record).await.unwrap();
        let db = orch.db.local.clone();
        let result = drive_mcp_until_terminal(orch, db, record).await;
        assert!(result.contains(expected), "expected {expected}: {result}");
    }
}
#[tokio::test]
async fn late_durable_park_preserves_native_goal_successor_and_duplicate_result() {
    use cairn_core::internal::agent_process::completion::{
        SessionLifetime, SessionTurnCompletion, SessionTurnOutcome, TurnFailureDisposition,
    };
    use cairn_core::internal::orchestrator::lifecycle::{
        apply_codex_turn_completion, CodexTurnContext,
    };
    let (orch, record, requests, goal_status) = owned_goal_env().await;
    orch.turn_end_tails.set_inline(true);
    let identity = orch
        .process_state
        .capture_process_identity(&record.run_id)
        .unwrap();
    let owner = orch
        .process_state
        .capture_turn_owner(&record.run_id, &record.turn_id)
        .unwrap();
    apply_codex_turn_completion(
        &orch,
        &orch.db.local,
        &orch.services.emitter,
        &record.run_id,
        Some(&record.session_id),
        SessionTurnCompletion {
            outcome: SessionTurnOutcome::Completed,
            usage: Default::default(),
            session_lifetime: SessionLifetime::Persistent,
        },
        CodexTurnContext {
            accounting_only: false,
            process_identity: identity.clone(),
            owner: Some(owner.clone()),
            failure_disposition: TurnFailureDisposition::Unhandled,
            fatal_cause: None,
        },
    );
    let admission = cairn_core::execution::jobs::admit_codex_goal_turn(
        &orch,
        orch.db.local.clone(),
        &record.run_id,
        &record.session_id,
        &record.job_id,
        "native-successor",
        None,
    )
    .unwrap();
    let cairn_core::execution::jobs::CodexGoalTurnAdmission::Admitted(successor) = admission else {
        panic!("native successor must be admitted before the late wait");
    };
    orch.process_state
        .begin_turn_if_identity(&identity, &successor)
        .unwrap();
    let requests_before = requests.lock().unwrap().len();

    let handoff = suspend(&orch, &orch.db.local, &record).await.unwrap();
    assert_eq!(
        orch.process_state
            .get_current_turn_id(&record.run_id)
            .as_deref(),
        Some(successor.as_str())
    );
    assert!(handoff.parked().await);
    for _ in 0..2 {
        cairn_core::internal::orchestrator::lifecycle::park_owned_turn(
            &orch,
            &record.run_id,
            Some(&owner),
        )
        .unwrap();
        resolve(&orch, &orch.db.local, &record, ELAPSED, false)
            .await
            .unwrap();
        assert_eq!(
            orch.process_state
                .get_current_turn_id(&record.run_id)
                .as_deref(),
            Some(successor.as_str())
        );
    }
    assert_eq!(
        requests.lock().unwrap().len(),
        requests_before,
        "late park must send no pause, interrupt, or prompt"
    );
    assert_eq!(*goal_status.lock().unwrap(), "active");
    assert_eq!(tool_results(&orch).await.len(), 1);
    assert!(
        wait_resolved_turns(&orch).await.is_empty(),
        "the existing native successor owns the single continuation"
    );
    assert_eq!(
        load_resolution(&orch.db.local, &record.id)
            .await
            .unwrap()
            .unwrap()
            .0,
        "resolved"
    );
}
#[tokio::test]
async fn native_goal_turn_waits_for_durable_suspension_successor() {
    let (orch, record, _) = durable_env().await;
    cairn_core::execution::jobs::admit_codex_goal_turn(
        &orch,
        orch.db.local.clone(),
        "run-1",
        "session-1",
        "job-1",
        "provider-without-wait",
        None,
    )
    .expect_err("a running head without a durable wait is an invariant failure");

    insert(&orch.db.local, &record).await.unwrap();

    for provider_turn_id in ["provider-parked", "provider-parked"] {
        assert_eq!(
            cairn_core::execution::jobs::admit_codex_goal_turn(
                &orch,
                orch.db.local.clone(),
                "run-1",
                "session-1",
                "job-1",
                provider_turn_id,
                None,
            )
            .unwrap(),
            cairn_core::execution::jobs::CodexGoalTurnAdmission::Deferred {
                predecessor_turn_id: "pred-turn".to_string(),
                fence: cairn_session::backends::codex::runtime::GoalTurnFence::DurableWait,
            }
        );
    }
    assert!(wait_resolved_turns(&orch).await.is_empty());

    register_warm(&orch);
    resolve(&orch, &orch.db.local, &record, ELAPSED, false)
        .await
        .unwrap();
    let successors = wait_resolved_turns(&orch).await;
    assert_eq!(successors.len(), 1);
    assert_eq!(successors[0].1, "running");

    for _ in 0..2 {
        assert_eq!(
            cairn_core::execution::jobs::admit_codex_goal_turn(
                &orch,
                orch.db.local.clone(),
                "run-1",
                "session-1",
                "job-1",
                "provider-resumed",
                Some(&successors[0].0),
            )
            .unwrap(),
            cairn_core::execution::jobs::CodexGoalTurnAdmission::Admitted(successors[0].0.clone())
        );
    }
    assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
}
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_wait_still_lands_after_its_idle_process_is_released() {
    for grounds in [
        cairn_core::internal::orchestrator::lifecycle::RetireGrounds::PipePressure,
        cairn_core::internal::orchestrator::lifecycle::RetireGrounds::PipeBudget,
    ] {
        parked_wait_lands_after_release(grounds).await;
    }
}

async fn parked_wait_lands_after_release(
    grounds: cairn_core::internal::orchestrator::lifecycle::RetireGrounds,
) {
    let (mut orch, record, _) = durable_env().await;
    orch.warm_gc = Some(Arc::new(
        cairn_core::internal::agent_process::gc::WarmProcessGC::new(6),
    ));
    insert(&orch.db.local, &record).await.unwrap();
    orch.db
        .local
        .execute(
            "INSERT INTO job_terminals(id,job_id,session_id,command,status,created_at,slug)
                 VALUES('terminal','job-1','terminal-session','sleep 100','running',1,'dev')",
            (),
        )
        .await
        .unwrap();
    register_warm(&orch);
    let released =
        cairn_core::internal::orchestrator::lifecycle::retire_unowned_idle(&orch, "run-1", grounds);
    assert!(released.is_ok(), "{released:?}");
    assert!(!orch.process_state.is_warm("run-1"));

    let resolved = resolve(&orch, &orch.db.local, &record, ELAPSED, false).await;
    let successors = wait_resolved_turns(&orch).await;
    assert_eq!(successors.len(), 1, "the wake lands ({resolved:?})");
    let successor = successors[0].0.clone();
    let text = |sql: &'static str, id: String| {
        let db = orch.db.local.clone();
        async move { db.query_one(sql, (id,), |row| row.text(0)).await.unwrap() }
    };
    assert_eq!(
        text("SELECT job_id FROM turns WHERE id=?1", successor).await,
        "job-1"
    );
    assert_eq!(
        text(
            "SELECT status FROM sessions WHERE id=?1",
            "session-1".into()
        )
        .await,
        "open"
    );
    assert_eq!(
        text(
            "SELECT status FROM job_terminals WHERE id=?1",
            "terminal".into()
        )
        .await,
        "running"
    );
}
const ELAPSED: &str = r#"{"outcome":"elapsed","elapsedMs":1,"deadlineMs":1}"#;
const EXITED: &str = r#"{"outcome":"exited","terminal":"t","exitCode":0}"#;
async fn tool_result_errors(orch: &Orchestrator) -> Vec<bool> {
    tool_results(orch)
        .await
        .into_iter()
        .map(|(_, data)| {
            let event: serde_json::Value = serde_json::from_str(&data).unwrap();
            event
                .get("isError")
                .or_else(|| event.get("is_error"))
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false)
        })
        .collect()
}
#[tokio::test]
async fn a_resumed_answer_carries_its_error_flag() {
    let (orch, record, _) = durable_env().await;
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);
    resolve(
        &orch,
        &orch.db.local,
        &record,
        Answer::new("1 of 1 item failed: item 1 exited 1.", true),
        false,
    )
    .await
    .unwrap();
    assert_eq!(tool_result_errors(&orch).await, vec![true]);
    assert!(stored_is_error(&orch.db.local, &record.id).await.unwrap());

    let (orch, record, _) = durable_env().await;
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);
    resolve(&orch, &orch.db.local, &record, ELAPSED, false)
        .await
        .unwrap();
    assert_eq!(tool_result_errors(&orch).await, vec![false]);
}
#[tokio::test]
async fn a_replayed_resolution_keeps_its_recorded_error_flag() {
    let (orch, base, _) = durable_env().await;
    let record = Record {
        id: "wait-error-replay".into(),
        ..base
    };
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);
    arm_result_append_failures(&record.id, 1);

    drive_resolution(
        &orch,
        &orch.db.local,
        &record,
        Answer::new("Run cancelled before it finished.", true),
        false,
    )
    .await;

    assert_eq!(tool_result_errors(&orch).await, vec![true]);
}
async fn wait_whose_turn_ended(orch: &Orchestrator, base: Record, id: &str) -> Record {
    let record = Record {
        id: id.into(),
        ..base
    };
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(orch);
    orch.db
        .local
        .execute(
            "INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,predecessor_id,created_at,updated_at) VALUES ('next','session-1','run-1','job-1',2,'yielded','initial','pred-turn',2,2)",
            (),
        )
        .await
        .unwrap();
    record
}
async fn batch_standing(orch: &Orchestrator) -> (String, Option<String>, Option<bool>) {
    orch.db
        .local
        .query_one(
            "SELECT d.state,d.verdict,json_extract(w.late_tool_result_json,'$.is_error')
             FROM run_batch_detached d
             LEFT JOIN suppressed_wakes w ON w.source_kind='run_batch' AND w.source_ref=d.request_id
             WHERE d.request_id='request-1'",
            (),
            |r| {
                Ok((
                    r.text(0)?,
                    r.opt_text(1)?,
                    r.opt_i64(2)?.map(|error| error != 0),
                ))
            },
        )
        .await
        .unwrap()
}
#[tokio::test]
async fn a_batch_keeps_its_verdict_when_its_delivery_is_retried_or_redriven() {
    for (verdict, is_error) in [("succeeded", false), ("2 of 3 items failed", true)] {
        for restarted in [false, true] {
            let (orch, base, _) = durable_env().await;
            let record =
                wait_whose_turn_ended(&orch, run_batch_record(&base, false), "wait-verdict").await;
            let deliver = adopted::deliver_batch_result(
                &orch,
                &orch.db.local,
                "request-1",
                verdict,
                "the batch's output",
            );
            if restarted {
                arm_result_append_failures(&record.id, usize::MAX);
                tokio::select! {
                    biased;
                    () = await_wait_state(&orch, &record.id, "resolving") => {}
                    () = deliver => panic!("the delivery ended before the restart"),
                }
                arm_result_append_failures(&record.id, 0);
                reconcile(&orch).await;
                await_wait_state(&orch, &record.id, "resolved").await;
                for _ in 0..400 {
                    if batch_standing(&orch).await.0 != "running" {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            } else {
                arm_result_append_failures(&record.id, 1);
                deliver.await;
            }
            assert_eq!(
                batch_standing(&orch).await,
                ("settled".into(), Some(verdict.into()), Some(is_error)),
                "restarted: {restarted}"
            );
        }
    }
}
#[tokio::test]
async fn a_lost_or_cancelled_batch_is_not_left_running_when_its_delivery_is_retried() {
    use cairn_core::runs::batches::{cancel, PersistedSettlement, PlacedOn};
    for cancelled in [false, true] {
        let (orch, base, _) = durable_env().await;
        let mut record = run_batch_record(&base, false);
        with_settlement(
            &mut record,
            PersistedSettlement::for_test(
                None,
                None,
                Some(PlacedOn {
                    executor_id: "exec-a".into(),
                    name: "exec-a".into(),
                }),
            ),
        );
        let record = wait_whose_turn_ended(&orch, record, "wait-lost").await;
        let _frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        arm_result_append_failures(&record.id, 1);

        if cancelled {
            cancel::cancel_batch(
                &orch,
                &orch.db.local,
                "request-1",
                "operator",
                Duration::ZERO,
            )
            .await;
        } else {
            adopted::judge_unheard(&orch).await;
        }

        assert_eq!(wait_row(&orch, &record.id).await.0, "resolved");
        let (state, _, is_error) = batch_standing(&orch).await;
        assert_eq!(state, if cancelled { "lost" } else { "settled" });
        assert_eq!(is_error, Some(true), "cancelled: {cancelled}");
    }
}
#[tokio::test]
async fn an_answer_that_omits_its_batchs_standing_still_settles_it() {
    let (orch, base, _) = durable_env().await;
    let record =
        wait_whose_turn_ended(&orch, run_batch_record(&base, false), "wait-unstated").await;
    arm_result_append_failures(&record.id, 1);

    drive_resolution(
        &orch,
        &orch.db.local,
        &record,
        "Run cancelled before it finished.",
        false,
    )
    .await;

    assert_eq!(
        batch_standing(&orch).await,
        (
            "settled".into(),
            Some("it was cancelled".into()),
            Some(true)
        )
    );
}
#[tokio::test]
async fn a_released_batch_keeps_running_when_its_release_is_retried() {
    let (orch, base, _) = durable_env().await;
    let record =
        wait_whose_turn_ended(&orch, run_batch_record(&base, false), "wait-released").await;
    orch.adoption.backdate_for_test(adopted::RELEASE_AFTER);
    arm_result_append_failures(&record.id, 1);

    adopted::judge_unheard(&orch).await;

    assert_eq!(wait_row(&orch, &record.id).await.0, "resolved");
    assert_eq!(
        batch_standing(&orch).await,
        ("running".into(), None, None),
        "nothing has reported on the batch yet"
    );

    adopted::deliver_batch_result(
        &orch,
        &orch.db.local,
        "request-1",
        "succeeded",
        "finished while away",
    )
    .await;
    assert_eq!(
        batch_standing(&orch).await,
        ("settled".into(), Some("succeeded".into()), Some(false))
    );
}
#[tokio::test]
async fn a_failed_result_append_is_retried_without_a_restart() {
    let (orch, base, _) = durable_env().await;
    let record = Record {
        id: "wait-append-flake".into(),
        ..base
    };
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);
    arm_result_append_failures(&record.id, 1);

    drive_resolution(&orch, &orch.db.local, &record, ELAPSED, false).await;

    assert_eq!(
        tool_results(&orch).await.len(),
        1,
        "the call is answered once, without a restart"
    );
    assert_eq!(wait_row(&orch, &record.id).await.0, "resolved");
    let successors = wait_resolved_turns(&orch).await;
    assert_eq!(successors.len(), 1, "exactly one WaitResolved successor");
    assert_eq!(successors[0].1, "running", "the turn resumed");
    assert!(
        live_resolvers(&orch).is_empty(),
        "the guard is released once the resolution lands"
    );
}
#[tokio::test]
async fn a_failing_resolution_for_a_finished_job_settles_instead_of_retrying() {
    let (orch, base, _) = durable_env().await;
    let record = Record {
        id: "wait-finished-job".into(),
        ..base
    };
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);
    orch.db
        .local
        .execute("UPDATE jobs SET status='cancelled' WHERE id='job-1'", ())
        .await
        .unwrap();
    arm_result_append_failures(&record.id, 50);

    drive_resolution(&orch, &orch.db.local, &record, ELAPSED, false).await;

    let (state, resolution, _) = wait_row(&orch, &record.id).await;
    assert_eq!(state, "cancelled");
    let resolution = resolution.unwrap();
    assert!(
        resolution.contains("elapsedMs"),
        "the stored result is kept: {resolution}"
    );
    assert_eq!(
        remaining_result_append_failures(&record.id),
        49,
        "settled after one failure, not retried"
    );
    assert!(wait_resolved_turns(&orch).await.is_empty());
}
async fn set_resolving(orch: &Orchestrator, id: &str, resolution: &str, age: Duration) {
    let at = chrono::Utc::now().timestamp_millis() - age.as_millis() as i64;
    orch.db
            .local
            .execute(
                "UPDATE agent_waits SET state='resolving',resolution_json=?2,resolving_at=?3 WHERE id=?1",
                (id.to_string(), resolution.to_string(), at),
            )
            .await
            .unwrap();
}
const STALE: Duration = Duration::from_secs(180);
#[tokio::test]
async fn the_sweep_redrives_a_stale_resolving_row_with_no_live_resolver() {
    let (orch, base, _) = durable_env().await;
    let record = Record {
        id: "wait-sweep-stale".into(),
        ..base
    };
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);

    set_resolving(&orch, &record.id, ELAPSED, Duration::ZERO).await;
    assert_eq!(
        sweep_stuck_resolutions(&orch).await,
        SweepOutcome::default(),
        "a row that only just entered resolving is not stuck yet"
    );

    set_resolving(&orch, &record.id, ELAPSED, STALE).await;
    assert_eq!(
        sweep_stuck_resolutions(&orch).await,
        SweepOutcome {
            redriven: 1,
            settled: 0
        }
    );
    await_wait_state(&orch, &record.id, "resolved").await;

    assert_eq!(tool_results(&orch).await.len(), 1);
    let successors = wait_resolved_turns(&orch).await;
    assert_eq!(successors.len(), 1);
    assert_eq!(successors[0].1, "running");
}
#[tokio::test]
async fn the_sweep_does_not_double_drive_a_resolver_in_collision_backoff() {
    let (orch, base, _) = durable_env().await;
    let record = Record {
        id: "wait-sweep-collision".into(),
        ..base
    };
    insert(&orch.db.local, &record).await.unwrap();
    insert_foreign_successor(&orch, "pending").await;
    register_warm(&orch);

    let driver = cairn_common::task::spawn({
        let (orch, record) = (orch.clone(), record.clone());
        async move {
            drive_resolution(&orch, &orch.db.local, &record, ELAPSED, false).await;
        }
    });
    for _ in 0..400 {
        if live_resolvers(&orch).contains(&record.id) && tool_result_count(&orch).await == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(live_resolvers(&orch).contains(&record.id));
    assert_eq!(wait_row(&orch, &record.id).await.0, "resolving");

    set_resolving(&orch, &record.id, ELAPSED, STALE).await;
    assert_eq!(
        sweep_stuck_resolutions(&orch).await,
        SweepOutcome::default(),
        "the sweep must not re-drive a row its live resolver holds"
    );

    orch.db
        .local
        .execute("UPDATE turns SET state='running' WHERE id='foreign'", ())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), driver)
        .await
        .expect("the live resolver finishes once the foreign successor starts")
        .unwrap();

    assert_eq!(tool_results(&orch).await.len(), 1);
    assert!(wait_resolved_turns(&orch).await.is_empty());
    assert_eq!(wait_row(&orch, &record.id).await.0, "resolved");
    assert!(live_resolvers(&orch).is_empty());
}
#[tokio::test]
async fn the_orphan_sweep_rearms_a_pending_wait_nothing_watches() {
    let (orch, base, _) = durable_env().await;
    let record = Record {
        id: "wait-orphaned".into(),
        ..base
    };
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);
    assert_eq!(
        sweep_orphaned_waits(&orch).await,
        0,
        "a wait armed just now is still its arm path's"
    );

    let aged = chrono::Utc::now().timestamp_millis() - STALE.as_millis() as i64;
    orch.db
        .local
        .execute(
            "UPDATE agent_waits SET created_at=?2 WHERE id=?1",
            (record.id.clone(), aged),
        )
        .await
        .unwrap();
    let watching = claim_trigger(&orch, &record.id).unwrap();
    assert_eq!(sweep_orphaned_waits(&orch).await, 0, "a trigger watches it");
    drop(watching);
    let resolving = claim_resolver(&orch, &record.id).unwrap();
    assert_eq!(sweep_orphaned_waits(&orch).await, 0, "a resolver holds it");
    drop(resolving);

    assert_eq!(sweep_orphaned_waits(&orch).await, 1);
    await_wait_state(&orch, &record.id, "resolved").await;
    assert_eq!(sweep_orphaned_waits(&orch).await, 0);
    assert_eq!(tool_results(&orch).await.len(), 1);
    let successors = wait_resolved_turns(&orch).await;
    assert_eq!(successors.len(), 1, "exactly one WaitResolved successor");
}
#[tokio::test]
async fn the_sweep_releases_a_stale_claim_with_no_event_but_not_a_fresh_one() {
    let (orch, base, _) = durable_env().await;
    let record = Record {
        id: "wait-sweep-claim".into(),
        ..base
    };
    insert(&orch.db.local, &record).await.unwrap();
    let call = SuspendedCall::of(&record);
    assert!(claim_result_delivery(&orch.db.local, &record.id)
        .await
        .unwrap());

    reclaim_interrupted_delivery(&orch.db.local, &call, Some(STUCK_AFTER)).await;
    assert!(
        wait_row(&orch, &record.id).await.2.is_some(),
        "a fresh claim may be a live append"
    );

    let old = chrono::Utc::now().timestamp_millis() - STALE.as_millis() as i64;
    orch.db
        .local
        .execute(
            "UPDATE agent_waits SET result_stored_at=?2 WHERE id=?1",
            (record.id.clone(), old),
        )
        .await
        .unwrap();
    reclaim_interrupted_delivery(&orch.db.local, &call, Some(STUCK_AFTER)).await;
    assert_eq!(
        wait_row(&orch, &record.id).await.2,
        None,
        "an old claim with nothing behind it is released"
    );
}
#[tokio::test]
async fn a_stuck_row_whose_job_finished_is_settled_by_one_sweep_and_not_redriven() {
    let (orch, base, _) = durable_env().await;
    let record = Record {
        id: "wait-sweep-finished".into(),
        ..base
    };
    insert(&orch.db.local, &record).await.unwrap();
    set_resolving(&orch, &record.id, ELAPSED, STALE).await;
    orch.db
        .local
        .execute("UPDATE jobs SET status='cancelled' WHERE id='job-1'", ())
        .await
        .unwrap();

    assert_eq!(
        sweep_stuck_resolutions(&orch).await,
        SweepOutcome {
            redriven: 0,
            settled: 1
        }
    );
    let (state, resolution, _) = wait_row(&orch, &record.id).await;
    assert_eq!(state, "cancelled");
    assert!(resolution.unwrap().contains("job is cancelled"));
    assert_eq!(
        sweep_stuck_resolutions(&orch).await,
        SweepOutcome::default(),
        "a settled row is not picked up again"
    );
    assert!(tool_results(&orch).await.is_empty());
    assert!(wait_resolved_turns(&orch).await.is_empty());
}
#[tokio::test]
async fn stuck_resolutions_tell_a_failure_from_a_guarded_collision_wait() {
    let (orch, base, _) = durable_env().await;
    let record = Record {
        id: "wait-stuck-phases".into(),
        ..base
    };
    insert(&orch.db.local, &record).await.unwrap();
    let jobs = ["job-1".to_string()];
    let now = || chrono::Utc::now().timestamp_millis();
    let none = HashSet::new();

    set_resolving(&orch, &record.id, ELAPSED, Duration::ZERO).await;
    assert!(stuck_resolutions(&orch.db.local, &jobs, now(), &none)
        .await
        .unwrap()
        .is_empty());

    set_resolving(&orch, &record.id, ELAPSED, STALE).await;
    let stuck = stuck_resolutions(&orch.db.local, &jobs, now(), &none)
        .await
        .unwrap();
    assert_eq!(stuck.len(), 1);
    assert_eq!(stuck[0].wait_id, record.id);
    assert_eq!(stuck[0].phase, StuckPhase::Delivering);

    store_result_once(&orch, &orch.db.local, &record, ELAPSED)
        .await
        .unwrap();
    let stuck = stuck_resolutions(&orch.db.local, &jobs, now(), &none)
        .await
        .unwrap();
    assert_eq!(stuck[0].phase, StuckPhase::Resuming);

    let _guard = claim_resolver(&orch, &record.id).unwrap();
    let stuck = stuck_resolutions(&orch.db.local, &jobs, now(), &live_resolvers(&orch))
        .await
        .unwrap();
    assert_eq!(stuck[0].phase, StuckPhase::AwaitingContinuation);
}
#[tokio::test]
async fn startup_reconcile_redrives_a_resolving_mcp_continuation_row() {
    let (orch, base, _) = durable_env().await;
    let record = Record {
        id: "wait-mcp-resolving".into(),
        condition: Condition::McpContinuation { state: mcp_state() },
        deadline: None,
        ..base
    };
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);
    set_resolving(&orch, &record.id, "mcp tool finished", Duration::ZERO).await;

    reconcile(&orch).await;
    await_wait_state(&orch, &record.id, "resolved").await;

    let results = tool_results(&orch).await;
    assert_eq!(results.len(), 1);
    assert!(results[0].1.contains("mcp tool finished"), "{results:?}");
    assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
}
#[tokio::test]
async fn duplicate_resolution_creates_no_second_successor_or_result() {
    let (orch, record, _) = durable_env().await;
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);

    resolve(&orch, &orch.db.local, &record, ELAPSED, false)
        .await
        .unwrap();
    resolve(&orch, &orch.db.local, &record, ELAPSED, false)
        .await
        .unwrap();

    assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
    assert_eq!(tool_result_count(&orch).await, 1);
    assert_eq!(wait_state(&orch).await, "resolved");
}
#[tokio::test]
async fn a_restarted_operator_request_wait_answers_its_withdrawal_once() {
    let (orch, mut record, _) = durable_env().await;
    record.condition = Condition::OperatorRequest {
        request_id: "request-wait".into(),
        contribution_id: Some("withdrawn".into()),
        settled_attempts: vec![],
    };
    record.deadline = None;
    orch.db
            .local
            .execute_script(
                "INSERT INTO request_cohorts(id,workspace_id,kind,state,created_at,updated_at)
                 VALUES('cohort-wait','default','rebuild','open',1,1);
                 INSERT INTO requests(id,workspace_id,kind,target_identity,cohort_id,state,created_at,updated_at)
                 VALUES('request-wait','default','rebuild','install','cohort-wait','open',1,1);
                 INSERT INTO request_cohort_members(cohort_id,request_id)
                 VALUES('cohort-wait','request-wait');",
            )
            .await
            .unwrap();
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);
    assert_eq!(wait_state(&orch).await, "pending");
    orch.db
            .local
            .execute_script(
                "INSERT INTO request_requesters(id,request_id,origin_uri,run_id,principal_json,wake_destination,rationale,requirements_json,normalized_target_json,filing_key,active,created_at,answered_by_call,withdrawal_json)
                 VALUES
                     ('withdrawn','request-wait','issue-a','run-1','{\"kind\":\"agent\",\"node\":\"cairn://p/cairn/1/1/builder\"}','home-a','a','{}','{}','a',0,1,1,'{\"withdrawer_uri\":\"cairn://p/cairn/t/t-parent\",\"reason\":\"obsolete\",\"at\":2}'),
                     ('active','request-wait','issue-b','run-b','{\"kind\":\"agent\",\"node\":\"cairn://p/cairn/2/1/builder\"}','home-b','b','{}','{}','b',1,1,1,NULL);
                 INSERT INTO request_outbox(id,request_id,kind,payload_json,created_at)
                 VALUES('changed-wait','request-wait','changed','{}',1);",
            )
            .await
            .unwrap();
    let legacy = Record {
        condition: serde_json::from_value(serde_json::json!({
            "kind": "operator_request",
            "request_id": "request-wait",
        }))
        .unwrap(),
        ..record.clone()
    };
    let answer = tokio::time::timeout(
        Duration::from_secs(1),
        cairn_core::operator_requests::wait::parked_trigger(&orch, &orch.db.local, &legacy),
    )
    .await
    .expect("legacy park recovers the only held contribution from this run");
    assert!(answer.contains("obsolete"), "{answer}");

    reconcile(&orch).await;
    for _ in 0..200 {
        if wait_state(&orch).await == "resolved" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(wait_state(&orch).await, "resolved");

    orch.db
        .local
        .execute(
            "UPDATE request_outbox SET delivered_at=NULL WHERE id='changed-wait'",
            (),
        )
        .await
        .unwrap();
    cairn_core::operator_requests::delivery::drain_once(&orch)
        .await
        .unwrap();
    cairn_core::operator_requests::wait::resolve_parked(
        orch.clone(),
        orch.db.local.clone(),
        record.clone(),
    )
    .await;

    assert_eq!(tool_result_count(&orch).await, 1, "one answer for the call");
    assert_eq!(
        wait_resolved_turns(&orch).await.len(),
        1,
        "one continuation"
    );
    let answer: String = orch
        .db
        .local
        .query_one(
            "SELECT data FROM events WHERE event_type='tool_result'",
            (),
            |r| r.text(0),
        )
        .await
        .unwrap();
    assert!(answer.contains("cairn://p/cairn/t/t-parent"), "{answer}");
    assert!(answer.contains("obsolete"), "{answer}");
}

#[tokio::test]
async fn a_restart_after_a_not_started_hand_back_delivers_the_notice_once() {
    let (orch, mut record, _) = durable_env().await;
    record.condition = Condition::OperatorRequest {
        request_id: "request-wait".into(),
        contribution_id: None,
        settled_attempts: vec![],
    };
    record.deadline = None;
    orch.db
            .local
            .execute_script(
                "INSERT INTO request_cohorts(id,workspace_id,kind,state,created_at,updated_at)
                 VALUES('cohort-wait','default','rebuild','open',1,1);
                 INSERT INTO requests(id,workspace_id,kind,target_identity,cohort_id,state,created_at,updated_at)
                 VALUES('request-wait','default','rebuild','install','cohort-wait','open',1,1);",
            )
            .await
            .unwrap();
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);
    let notice = "[Run request not started] cairn://requests/9 on local: no machine has taken it";
    assert!(
        resolve_with_hand_back(&orch.db.local, &record, "cairn://p/prj/1/1/builder", notice)
            .await
            .unwrap()
    );
    orch.db
            .local
            .execute(
                "UPDATE requests SET state='declined',report_json='{\"decision\":\"declined\",\"reason\":\"not on a Friday\"}' WHERE id='request-wait'",
                (),
            )
            .await
            .unwrap();

    reconcile(&orch).await;
    await_wait_state(&orch, "wait-1", "resolved").await;
    let delivered = tool_results(&orch).await;
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert!(
        delivered[0].1.contains("[Run request not started]"),
        "the original call gets the notice: {}",
        delivered[0].1
    );
    assert!(!delivered[0].1.contains("not on a Friday"));

    cairn_core::operator_requests::wait::resolve_parked(
        orch.clone(),
        orch.db.local.clone(),
        record.clone(),
    )
    .await;
    assert_eq!(tool_result_count(&orch).await, 1, "one answer for the call");
}

async fn insert_foreign_successor(orch: &Orchestrator, state: &str) {
    let state = state.to_string();
    orch.db
            .local
            .execute(
                "INSERT INTO turns (id,session_id,run_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at) VALUES ('foreign','session-1','run-1','job-1',2,'pred-turn',?1,'follow_up',2,2)",
                (state,),
            )
            .await
            .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE jobs SET current_turn_id='foreign' WHERE id='job-1'",
            (),
        )
        .await
        .unwrap();
}
async fn durable_wait_notices(orch: &Orchestrator) -> Vec<(String, Option<i64>)> {
    orch.db
            .local
            .query_all(
                "SELECT content, delivered_at FROM suppressed_wakes WHERE job_id='job-1' AND source_kind=?1 ORDER BY created_at",
                params![cairn_core::internal::orchestrator::wakes::SOURCE_KIND_DURABLE_WAIT],
                |r| Ok((r.text(0)?, r.opt_i64(1)?)),
            )
            .await
            .unwrap()
}
#[tokio::test]
async fn collision_with_running_continuation_records_result_and_resolves() {
    let (orch, record, _) = durable_env().await;
    insert(&orch.db.local, &record).await.unwrap();
    insert_foreign_successor(&orch, "running").await;
    register_warm(&orch);

    for _ in 0..2 {
        resolve(&orch, &orch.db.local, &record, ELAPSED, false)
            .await
            .unwrap();
    }

    let notices = durable_wait_notices(&orch).await;
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(notices[0].0.contains(ELAPSED), "{notices:?}");
    assert_eq!(notices[0].1, None, "the running turn has not taken it yet");
    assert!(
        wait_resolved_turns(&orch).await.is_empty(),
        "no WaitResolved turn created on collision"
    );
    assert_eq!(
        turn_state_of(&orch, "foreign").await,
        "running",
        "foreign successor is left untouched"
    );
    assert_eq!(tool_result_count(&orch).await, 1);
    assert_eq!(wait_state(&orch).await, "resolved");
    let successor: Option<String> = orch
        .db
        .local
        .query_one(
            "SELECT successor_turn_id FROM agent_waits WHERE id='wait-1'",
            (),
            |r| r.opt_text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        successor, None,
        "foreign turn is not recorded as the successor"
    );
}
#[tokio::test]
async fn a_checks_wait_resolving_after_its_turn_moved_on_reaches_the_agent_once() {
    let (orch, base, _) = durable_env().await;
    let record = Record {
        condition: Condition::CheckRequests {
            uri: "cairn://p/prj/check-requests/7".into(),
            project_id: "p".into(),
            ids: vec!["7".into()],
        },
        ..base
    };
    insert(&orch.db.local, &record).await.unwrap();
    orch.db
        .local
        .execute("UPDATE turns SET state='complete' WHERE id='pred-turn'", ())
        .await
        .unwrap();
    insert_foreign_successor(&orch, "complete").await;
    register_warm(&orch);

    let verdict = r#"{"outcome":"settled","verdict":"failed"}"#;
    for _ in 0..2 {
        resolve(&orch, &orch.db.local, &record, verdict, false)
            .await
            .unwrap();
    }

    assert_eq!(wait_state(&orch).await, "resolved");
    assert_eq!(tool_result_count(&orch).await, 1);
    assert!(
        wait_resolved_turns(&orch).await.is_empty(),
        "the predecessor's successor is not hijacked or doubled"
    );
    let notices = durable_wait_notices(&orch).await;
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(notices[0].0.contains(verdict), "{notices:?}");
    let started: i64 = orch
        .db
        .local
        .query_one(
            "SELECT COUNT(*) FROM turns WHERE job_id='job-1' AND sequence>2",
            (),
            |r| r.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(started, 1, "exactly one turn starts to carry the result");
    assert!(
        notices[0].1.is_some(),
        "the started turn's prompt claimed the notice"
    );
}
#[tokio::test]
async fn diverted_batch_waits_deliver_once_with_a_structured_transcript() {
    for (request, settle_first, owner, inline) in [
        ("early", true, "job-1", false),
        ("late", false, "job-1", false),
        ("cross", false, "other", false),
        ("inline", false, "job-1", true),
        ("moved", false, "job-1", false),
    ] {
        let (orch, base, _) = durable_env().await;
        let db = &orch.db.local;
        if owner == "other" {
            db.execute(
                    "INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES ('other','e','i','p','Other','running',1,1,'other')",
                    (),
                ).await.unwrap();
        }
        let mut batch = detached::testing::running(request);
        batch.job_id = owner.into();
        batch.run_id = base.run_id.clone();
        db.execute(
                "INSERT INTO run_batch_requests (request_id,tool_use_id,job_id,run_id,project_id,received_ms,call_number) VALUES (?1,?2,?3,'run-1','p',1,12)",
                params![request, format!("batch-tool-{request}"), owner],
            ).await.unwrap();
        detached::insert(db, &batch).await.unwrap();
        let node = if owner == "other" { "other" } else { "builder" };
        let uri = format!("cairn://p/prj/1/1/{node}/calls/12");
        let record = Record {
            id: format!("wait-{request}"),
            tool_use_id: format!("wait-tool-{request}"),
            condition: Condition::Batch {
                uri: uri.clone(),
                request_id: request.into(),
                job_id: owner.into(),
                project: "prj".into(),
            },
            deadline: None,
            ..base.clone()
        };
        let settle = || async {
            assert!(
                detached::settle_and_deliver(&orch, db, request, "failed", "stderr:\nlarge output")
                    .await
            );
        };
        if settle_first {
            settle().await;
        }
        if request == "moved" {
            insert(db, &record).await.unwrap();
        } else {
            set_aside(&orch, db, &record).await.unwrap();
        }
        if inline {
            detached::settle_answered_inline(&orch, db, request, "failed", "failed").await;
        } else if !settle_first {
            settle().await;
        }
        if request == "moved" {
            insert_foreign_successor(&orch, "complete").await;
            db.execute("UPDATE turns SET state='complete' WHERE id='pred-turn'", ())
                .await
                .unwrap();
        }
        let answer = owned_wait::trigger(orch.clone(), db.clone(), record.clone())
            .await
            .unwrap();
        for _ in 0..2 {
            resolve(&orch, db, &record, answer.as_str(), false)
                .await
                .unwrap();
        }
        if request == "moved" {
            assert_eq!(deliver_stranded_resolutions(&orch, db).await, 0);
        }
        let notices = cairn_core::messages::side_channel::claim_pending_side_channel_for_job_async(
            db, "job-1",
        )
        .await
        .unwrap();
        assert_eq!(notices.len(), 1, "{request}");
        let notice = &notices[0];
        let result = notice.late_tool_result.as_ref().unwrap();
        assert_eq!(result.detail_uri.as_deref(), Some(uri.as_str()));
        assert!(result.is_error);
        assert_eq!(result.summary.lines().count(), 1);
        if inline || owner == "other" {
            assert_eq!(
                result.tool_use_id.as_deref(),
                Some(record.tool_use_id.as_str())
            );
            assert!(matches!(
                notice.origin,
                cairn_core::messages::side_channel::SideChannelOrigin::DurableWait { .. }
            ));
        } else {
            assert_eq!(result.tool_use_id, Some(format!("batch-tool-{request}")));
        }
        if settle_first {
            cairn_core::messages::transcript::insert_side_channel_events_sync(
                &orch,
                "run-1",
                Some("session-1"),
                None,
                &notices,
            )
            .unwrap();
        } else {
            assert!(cairn_core::messages::transcript::insert_side_channel_event(
                &orch,
                "run-1",
                Some("session-1"),
                notice,
                false,
            )
            .await
            .is_some());
        }
        let (count, stored_uri) = db
                .query_one(
                    "SELECT COUNT(*), MAX(latest_detail_uri) FROM suppressed_wakes WHERE job_id='job-1' AND (source_ref=?1 OR source_ref=?2)",
                    params![request, record.id.clone()],
                    |row| Ok((row.i64(0)?, row.opt_text(1)?)),
                )
                .await
                .unwrap();
        assert_eq!(count, 1, "{request}");
        assert_eq!(stored_uri.as_deref(), Some(uri.as_str()));
        let raw = db.query_one(
                "SELECT json_extract(data,'$.raw') FROM events WHERE event_type='system:message' AND json_extract(data,'$.raw.side_channel_notice_id')=?1",
                params![notice.id.clone()],
                |row| row.text(0),
            ).await.unwrap();
        let raw: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(raw["late_tool_result"], true);
        assert_eq!(raw["detail_uri"], uri);
        assert_eq!(raw["is_error"], true);
        assert_eq!(raw["tool_use_id"], serde_json::json!(result.tool_use_id));
        assert_eq!(raw["summary"], result.summary);
    }
}
#[tokio::test]
async fn diverted_owned_waits_classify_the_structured_answer_before_adjustments() {
    let (orch, base, _) = durable_env().await;
    let db = &orch.db.local;
    for (id, condition, answer, expected) in [
        (
            "red",
            Condition::Checks {
                uri: "cairn://p/prj/1/1/builder/checks".into(),
                job_id: base.job_id.clone(),
                suite: None,
                own: false,
            },
            r#"{"outcome":"settled","verdict":"failed"}"#,
            "checks failed",
        ),
        (
            "exit",
            Condition::Terminal {
                uri: "cairn://p/prj/1/1/builder/terminal/dev".into(),
                slug: "dev".into(),
                owner: None,
                on: TerminalWaitEvent::Exit,
                phrase: None,
            },
            r#"{"outcome":"exited","exitCode":2}"#,
            "terminal failed",
        ),
    ] {
        let record = Record {
            id: id.into(),
            tool_use_id: format!("tool-{id}"),
            condition,
            ..base.clone()
        };
        set_aside(&orch, db, &record).await.unwrap();
        let answer = format!("{answer}\nAdjusted: wait input.");
        resolve(&orch, db, &record, answer.as_str(), false)
            .await
            .unwrap();
        let notices = cairn_core::messages::side_channel::claim_pending_side_channel_for_job_async(
            db, "job-1",
        )
        .await
        .unwrap();
        assert_eq!(notices.len(), 1);
        let result = notices[0].late_tool_result.as_ref().unwrap();
        assert!(result.is_error);
        assert_eq!(result.summary, expected);
    }
}

#[tokio::test]
async fn a_set_aside_wait_wakes_its_complete_job_once_with_a_notice() {
    let (orch, record, _) = durable_env().await;
    set_aside(&orch, &orch.db.local, &record).await.unwrap();
    assert_eq!(
        turn_state_of(&orch, "pred-turn").await,
        "running",
        "a set-aside wait yields nothing"
    );
    assert_eq!(
        orch.db
            .local
            .query_opt_text("SELECT hold FROM agent_waits WHERE id='wait-1'", ())
            .await
            .unwrap()
            .as_deref(),
        Some(SET_ASIDE_HOLD)
    );
    for sql in [
        "UPDATE turns SET state='complete' WHERE id='pred-turn'",
        "UPDATE jobs SET status='complete' WHERE id='job-1'",
    ] {
        orch.db.local.execute(sql, ()).await.unwrap();
    }
    register_warm(&orch);

    for _ in 0..2 {
        resolve(&orch, &orch.db.local, &record, ELAPSED, false)
            .await
            .unwrap();
    }

    assert_eq!(wait_state(&orch).await, "resolved");
    assert_eq!(
        tool_result_count(&orch).await,
        0,
        "the call's answer is the end-of-turn settlement's"
    );
    assert!(wait_resolved_turns(&orch).await.is_empty());
    let notices = durable_wait_notices(&orch).await;
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(notices[0].0.contains(ELAPSED), "{notices:?}");
    assert!(
        notices[0].0.contains("ended before it answered"),
        "{notices:?}"
    );
    let started: i64 = orch
        .db
        .local
        .query_one(
            "SELECT COUNT(*) FROM turns WHERE job_id='job-1' AND sequence>1",
            (),
            |r| r.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(started, 1, "exactly one turn starts to carry the result");
    assert!(
        notices[0].1.is_some(),
        "the started turn's prompt claimed the notice"
    );
}
#[tokio::test]
async fn startup_hands_a_stranded_resolution_to_its_job_once() {
    let (orch, record, _) = durable_env().await;
    insert(&orch.db.local, &record).await.unwrap();
    insert_foreign_successor(&orch, "complete").await;
    for sql in [
            "UPDATE turns SET state='complete' WHERE id='pred-turn'",
            "UPDATE agent_waits SET state='resolved', resolution_json='{\"outcome\":\"elapsed\"}', resolved_at=3000 WHERE id='wait-1'",
        ] {
            orch.db.local.execute(sql, ()).await.unwrap();
        }
    register_warm(&orch);

    for _ in 0..2 {
        deliver_stranded_resolutions(&orch, &orch.db.local).await;
    }
    let notices = durable_wait_notices(&orch).await;
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(notices[0].0.contains("elapsed"), "{notices:?}");

    orch.db
        .local
        .execute("DELETE FROM suppressed_wakes", ())
        .await
        .unwrap();
    orch.db
            .local
            .execute(
                "INSERT INTO turns (id,session_id,run_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at) VALUES ('later','session-1','run-1','job-1',99,'foreign','complete','follow_up',4,4)",
                (),
            )
            .await
            .unwrap();
    assert_eq!(deliver_stranded_resolutions(&orch, &orch.db.local).await, 0);
}
#[tokio::test]
async fn collision_polls_while_unstarted_then_reconciliation_resolves_after_restart() {
    let (orch, record, _) = durable_env().await;
    insert(&orch.db.local, &record).await.unwrap();
    insert_foreign_successor(&orch, "pending").await;
    register_warm(&orch);

    let polling = tokio::time::timeout(
        Duration::from_millis(250),
        resolve(&orch, &orch.db.local, &record, ELAPSED, false),
    )
    .await;
    assert!(
            polling.is_err(),
            "resolver keeps waiting on an unstarted foreign successor instead of resolving or giving up"
        );
    assert_eq!(
        wait_state(&orch).await,
        "resolving",
        "wait stays resolving (durable ownership) while the run has not resumed"
    );
    assert!(wait_resolved_turns(&orch).await.is_empty());
    assert_eq!(tool_result_count(&orch).await, 1);

    orch.db
        .local
        .execute("UPDATE turns SET state='running' WHERE id='foreign'", ())
        .await
        .unwrap();
    resolve(&orch, &orch.db.local, &record, ELAPSED, true)
        .await
        .unwrap();

    assert!(wait_resolved_turns(&orch).await.is_empty());
    assert_eq!(turn_state_of(&orch, "foreign").await, "running");
    assert_eq!(tool_result_count(&orch).await, 1);
    assert_eq!(wait_state(&orch).await, "resolved");
}
async fn reconstruct_session(orch: &Orchestrator) {
    for sql in [
            "INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at) VALUES ('session-2','job-1','open','handle-2',2,2)",
            "UPDATE sessions SET status='closed', replaced_by_id='session-2' WHERE id='session-1'",
            "INSERT INTO runs (id,issue_id,project_id,job_id,status,session_id,created_at,updated_at) VALUES ('run-2','i','p','job-1','live','session-2',2,2)",
            "INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES ('new-turn','session-2','run-2','job-1',1,'running','initial',2,2)",
            "UPDATE jobs SET current_session_id='session-2', current_turn_id='new-turn' WHERE id='job-1'",
        ] {
            orch.db.local.execute(sql, ()).await.unwrap();
        }
}
fn successor_record(base: &Record) -> Record {
    Record {
        id: "wait-2".into(),
        session_id: "session-2".into(),
        run_id: "run-2".into(),
        turn_id: "new-turn".into(),
        tool_use_id: "tool-2".into(),
        ..base.clone()
    }
}
#[tokio::test]
async fn suspension_after_session_reconstruction_supersedes_the_abandoned_row() {
    let (orch, record, _) = durable_env().await;
    insert(&orch.db.local, &record).await.unwrap();
    reconstruct_session(&orch).await;
    register_warm_for(&orch, "run-2", "session-2");

    suspend(&orch, &orch.db.local, &successor_record(&record))
        .await
        .unwrap();

    assert_eq!(wait_row(&orch, "wait-2").await.0, "pending");
    assert_eq!(active_wait_count(&orch).await, 1);

    let (state, resolution, delivered) = wait_row(&orch, "wait-1").await;
    assert_eq!(state, "cancelled");
    assert!(
        resolution
            .as_deref()
            .unwrap_or_default()
            .contains("abandoned"),
        "unexpected abandonment resolution: {resolution:?}"
    );
    assert!(delivered.is_some(), "the abandoned call was answered");

    let results = tool_results(&orch).await;
    assert_eq!(results.len(), 1, "exactly one delivered result");
    assert_eq!(results[0].0.as_deref(), Some("pred-turn"));
    assert!(results[0].1.contains("tool-1") && results[0].1.contains("abandoned"));

    assert!(wait_resolved_turns(&orch).await.is_empty());
}
#[tokio::test]
async fn a_live_held_run_batch_survives_a_later_suspension_and_reaches_the_job() {
    let (orch, base, _) = durable_env().await;
    let mut held = run_batch_record(&base, false);
    if let Condition::RunBatch { request_id, .. } = &mut held.condition {
        *request_id = "live-held-request".into();
    }
    insert_as(&orch.db.local, &held, Establish::Hold)
        .await
        .unwrap();
    let live = detached::LiveBatch::claim_for_test("live-held-request");
    for sql in [
            "INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES ('later-turn','session-1','run-1','job-1',2,'running','initial',2,2)",
            "UPDATE jobs SET current_turn_id='later-turn' WHERE id='job-1'",
        ] {
            orch.db.local.execute(sql, ()).await.unwrap();
        }
    register_warm(&orch);
    let later = Record {
        id: "wait-2".into(),
        turn_id: "later-turn".into(),
        tool_use_id: "tool-2".into(),
        ..ten_minute_wait(base.clone())
    };
    suspend(&orch, &orch.db.local, &later).await.unwrap();
    assert_eq!(
        wait_row(&orch, "wait-1").await.0,
        "pending",
        "not abandoned"
    );
    assert_eq!(wait_row(&orch, "wait-2").await.0, "pending");

    drop(live);
    resolve(&orch, &orch.db.local, &held, "the batch's output", true)
        .await
        .unwrap();
    assert_eq!(wait_row(&orch, "wait-1").await.0, "resolved");
    let (state, output): (String, String) = orch
        .db
        .local
        .query_one(
            "SELECT state, output FROM run_batch_detached WHERE request_id='live-held-request'",
            (),
            |r| Ok((r.text(0)?, r.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(state, "settled");
    assert_eq!(output, "the batch's output");
    let notices = cairn_core::messages::side_channel::peek_pending_side_channel_for_job_async(
        &orch.db.local,
        "job-1",
    )
    .await
    .unwrap();
    assert_eq!(notices.len(), 1);
    assert!(
        wait_resolved_turns(&orch).await.is_empty(),
        "the turn the job moved past is not resumed"
    );
}
#[tokio::test]
async fn abandoned_run_batch_row_does_not_block_the_reconstructed_session() {
    let (orch, base, _) = durable_env().await;
    insert(&orch.db.local, &run_batch_record(&base, true))
        .await
        .unwrap();
    reconstruct_session(&orch).await;
    register_warm_for(&orch, "run-2", "session-2");

    suspend(&orch, &orch.db.local, &successor_record(&base))
        .await
        .unwrap();

    assert_eq!(wait_row(&orch, "wait-1").await.0, "cancelled");
    assert_eq!(wait_row(&orch, "wait-2").await.0, "pending");
    assert_eq!(active_wait_count(&orch).await, 1);
}
#[tokio::test]
async fn parking_a_turn_announces_the_yield() {
    let (orch, record, emitter) = durable_env_capturing().await;
    register_warm(&orch);

    suspend(&orch, &orch.db.local, &run_batch_record(&record, false))
        .await
        .unwrap();

    assert_eq!(turn_state_of(&orch, "pred-turn").await, "yielded");
    let announced = turn_changes(&emitter);
    assert_eq!(
        announced.len(),
        1,
        "one park, one announcement: {announced:?}"
    );
    assert_eq!(announced[0]["action"], "update");
    assert_eq!(announced[0]["jobId"], "job-1");
}
#[tokio::test]
async fn a_sibling_park_announces_nothing_new() {
    let (orch, record, emitter) = durable_env_capturing().await;
    register_warm(&orch);
    suspend(&orch, &orch.db.local, &record).await.unwrap();

    suspend(&orch, &orch.db.local, &sibling_record(&record))
        .await
        .unwrap();

    let announced = turn_changes(&emitter);
    assert_eq!(
        announced.len(),
        1,
        "one yield, one announcement: {announced:?}"
    );
}
#[tokio::test]
async fn one_call_still_cannot_park_itself_twice() {
    let (orch, record, _) = durable_env().await;
    register_warm(&orch);
    suspend(&orch, &orch.db.local, &record).await.unwrap();

    let duplicate = Record {
        id: "wait-2".into(),
        ..record.clone()
    };
    let error = match suspend(&orch, &orch.db.local, &duplicate).await {
        Ok(_) => panic!("one tool call must not be parked by two suspensions"),
        Err(error) => error,
    };

    assert_eq!(error, SUSPENSION_UNAVAILABLE);
    assert_eq!(wait_state(&orch).await, "pending");
    assert_eq!(active_wait_count(&orch).await, 1);
}
#[tokio::test]
async fn a_suspension_with_no_bound_call_is_refused() {
    let (orch, record, _) = durable_env().await;
    register_warm(&orch);
    let unbound = Record {
        tool_use_id: String::new(),
        ..record.clone()
    };

    let error = match suspend(&orch, &orch.db.local, &unbound).await {
        Ok(_) => panic!("a suspension with no call to answer must not be established"),
        Err(error) => error,
    };

    assert_eq!(error, SUSPENSION_UNAVAILABLE);
    assert_eq!(active_wait_count(&orch).await, 0);
}
#[tokio::test]
async fn a_parked_turn_is_still_findable_by_its_sibling_call() {
    let (orch, record, _) = durable_env().await;
    register_warm(&orch);

    assert_eq!(
        suspending_turn_id(&orch, &orch.db.local, "run-1").await,
        None
    );

    orch.process_state.begin_turn("run-1", "pred-turn");
    assert_eq!(
        suspending_turn_id(&orch, &orch.db.local, "run-1")
            .await
            .as_deref(),
        Some("pred-turn")
    );

    insert(&orch.db.local, &record).await.unwrap();
    orch.process_state.transition_to_warm("run-1");
    assert_eq!(orch.process_state.get_current_turn_id("run-1"), None);
    assert_eq!(
        suspending_turn_id(&orch, &orch.db.local, "run-1")
            .await
            .as_deref(),
        Some("pred-turn")
    );
}
#[tokio::test]
async fn two_parked_calls_in_one_turn_resume_it_once() {
    let (orch, first, _) = durable_env().await;
    let second = sibling_record(&first);
    register_warm(&orch);
    insert(&orch.db.local, &first).await.unwrap();
    insert(&orch.db.local, &second).await.unwrap();

    resolve(&orch, &orch.db.local, &first, ELAPSED, false)
        .await
        .unwrap();
    resolve(&orch, &orch.db.local, &second, EXITED, false)
        .await
        .unwrap();

    assert_eq!(
        wait_resolved_turns(&orch).await.len(),
        1,
        "a turn resumes once however many of its calls parked"
    );
    let results = tool_results(&orch).await;
    assert_eq!(
        results.len(),
        2,
        "each parked call is answered on its own id"
    );
    assert!(results.iter().any(|(_, data)| data.contains("tool-1")));
    assert!(results.iter().any(|(_, data)| data.contains("tool-2")));
    assert_eq!(wait_row(&orch, "wait-1").await.0, "resolved");
    assert_eq!(wait_row(&orch, "wait-2").await.0, "resolved");
    assert_eq!(active_wait_count(&orch).await, 0);
}
#[tokio::test]
async fn a_sibling_carries_the_batch_without_a_second_notice() {
    for (moved_past, batch_first) in [(false, true), (false, false), (true, true), (true, false)] {
        let (orch, base, _) = durable_env().await;
        let db = &orch.db.local;
        let first = Record {
            condition: Condition::Batch {
                uri: "cairn://p/prj/1/1/builder/batches/cohort".into(),
                request_id: "cohort".into(),
                job_id: base.job_id.clone(),
                project: "prj".into(),
            },
            ..base.clone()
        };
        let second = sibling_record(&base);
        if !moved_past {
            register_warm(&orch);
        }
        insert(db, &first).await.unwrap();
        insert(db, &second).await.unwrap();
        let batch = detached::DetachedBatch {
            job_id: base.job_id.clone(),
            run_id: base.run_id.clone(),
            ..detached::testing::running("cohort")
        };
        detached::insert(db, &batch).await.unwrap();
        let resolve_batch = || async {
            assert!(
                detached::settle_and_deliver(
                    &orch,
                    db,
                    "cohort",
                    "succeeded",
                    "cohort batch output"
                )
                .await
            );
            let answer = owned_wait::trigger(orch.clone(), db.clone(), first.clone())
                .await
                .unwrap();
            resolve(&orch, db, &first, answer.as_str(), false)
                .await
                .unwrap();
        };
        let resolve_sibling = || resolve(&orch, db, &second, ELAPSED, false);
        if batch_first {
            resolve_batch().await;
        } else {
            resolve_sibling().await.unwrap();
        }
        if moved_past {
            insert_foreign_successor(&orch, "complete").await;
        }
        if batch_first {
            resolve_sibling().await.unwrap();
        } else {
            resolve_batch().await;
        }
        let pending = db
                .query_one(
                    "SELECT COUNT(*) FROM suppressed_wakes WHERE source_ref='cohort' AND delivered_at IS NULL",
                    (),
                    |row| row.i64(0),
                )
                .await
                .unwrap();
        assert_eq!(pending, 0, "moved_past={moved_past}");
        if moved_past {
            let notices = durable_wait_notices(&orch).await;
            assert_eq!(notices.len(), 1);
            assert!(notices[0].0.contains("cohort batch output"));
            assert!(notices[0].0.contains(ELAPSED));
        } else {
            assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
        }
    }
}
#[tokio::test]
async fn the_first_call_to_settle_stands_down_without_a_successor() {
    let (orch, first, _) = durable_env().await;
    let second = sibling_record(&first);
    register_warm(&orch);
    insert(&orch.db.local, &first).await.unwrap();
    insert(&orch.db.local, &second).await.unwrap();

    resolve(&orch, &orch.db.local, &first, ELAPSED, false)
        .await
        .unwrap();

    assert_eq!(wait_row(&orch, "wait-1").await.0, "resolved");
    assert_eq!(tool_result_count(&orch).await, 1);
    let successor: Option<String> = orch
        .db
        .local
        .query_one(
            "SELECT successor_turn_id FROM agent_waits WHERE id='wait-1'",
            (),
            |r| r.opt_text(0),
        )
        .await
        .unwrap();
    assert_eq!(successor, None);
    assert!(wait_resolved_turns(&orch).await.is_empty());
    assert_eq!(orch.process_state.get_current_turn_id("run-1"), None);
    assert_eq!(wait_row(&orch, "wait-2").await.0, "pending");
}
#[tokio::test]
async fn a_crash_after_a_sibling_stood_down_resumes_from_the_driver_row() {
    let (orch, first, _) = durable_env().await;
    let second = sibling_record(&first);
    register_warm(&orch);
    insert(&orch.db.local, &first).await.unwrap();
    insert(&orch.db.local, &second).await.unwrap();
    resolve(&orch, &orch.db.local, &first, ELAPSED, false)
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE agent_waits SET state='resolving',resolution_json=?1 WHERE id='wait-2'",
            (EXITED,),
        )
        .await
        .unwrap();

    reconcile(&orch).await;
    for _ in 0..200 {
        if wait_row(&orch, "wait-2").await.0 == "resolved" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert_eq!(wait_row(&orch, "wait-2").await.0, "resolved");
    assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
    assert_eq!(
        tool_result_count(&orch).await,
        2,
        "each call keeps exactly one answer across the restart"
    );
}
#[tokio::test]
async fn superseding_a_turn_abandons_every_one_of_its_parked_calls() {
    let (orch, first, _) = durable_env().await;
    insert(&orch.db.local, &first).await.unwrap();
    insert(&orch.db.local, &sibling_record(&first))
        .await
        .unwrap();
    reconstruct_session(&orch).await;
    register_warm_for(&orch, "run-2", "session-2");

    let successor = Record {
        id: "wait-3".into(),
        tool_use_id: "tool-3".into(),
        ..successor_record(&first)
    };
    suspend(&orch, &orch.db.local, &successor).await.unwrap();

    for id in ["wait-1", "wait-2"] {
        let (state, resolution, delivered) = wait_row(&orch, id).await;
        assert_eq!(state, "cancelled", "{id} was left active");
        assert!(resolution
            .as_deref()
            .unwrap_or_default()
            .contains(ABANDONED_OUTCOME));
        assert!(delivered.is_some(), "{id}'s call was never answered");
    }
    assert_eq!(tool_results(&orch).await.len(), 2);
    assert_eq!(active_wait_count(&orch).await, 1);
    assert!(wait_resolved_turns(&orch).await.is_empty());
}
#[test]
fn a_single_parked_call_resumes_with_its_result_verbatim() {
    let calls = vec![parked(Condition::Duration, "tool-1", Some(ELAPSED))];
    assert_eq!(
        compose_resume_prompt(&calls, ELAPSED, "", usize::MAX),
        ELAPSED
    );
    assert_eq!(compose_resume_prompt(&[], ELAPSED, "", usize::MAX), ELAPSED);
}
#[test]
fn a_call_handed_over_to_an_inner_wait_is_left_out_of_the_prompt() {
    let calls = vec![
        parked(
            run_batch_condition(false, None),
            "tool-1",
            Some(TRANSFERRED_OUTCOME),
        ),
        parked(Condition::Duration, "tool-2", Some(ELAPSED)),
    ];
    assert_eq!(
        compose_resume_prompt(&calls, ELAPSED, "", usize::MAX),
        ELAPSED
    );
}
#[test]
fn a_call_that_answered_inline_is_left_out_of_the_prompt() {
    let calls = vec![
        parked(
            run_batch_condition(false, Some("cargo test")),
            "tool-1",
            Some(DELIVERED_INLINE_OUTCOME),
        ),
        parked(Condition::Duration, "tool-3", Some(ELAPSED)),
    ];
    assert_eq!(
        compose_resume_prompt(&calls, ELAPSED, "", usize::MAX),
        ELAPSED
    );
}
async fn wait_shape(orch: &Orchestrator) -> Vec<(String, String, String, Option<String>, i64)> {
    orch.db
            .local
            .query_all(
                "SELECT id, state, kind, hold, created_at FROM agent_waits WHERE run_id='run-1' AND tool_use_id='tool-1'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.opt_text(3)?, row.i64(4)?)),
            )
            .await
            .unwrap()
}
#[tokio::test]
async fn a_takeover_turns_the_batch_row_into_the_continuation_and_parks_it_once() {
    for held in [false, true] {
        let (orch, base, emitter) = durable_env_capturing().await;
        let batch = Record {
            created: base.created - 60_000,
            ..run_batch_record(&base, false)
        };
        if held {
            insert_as(&orch.db.local, &batch, Establish::Hold)
                .await
                .unwrap();
        } else {
            insert(&orch.db.local, &batch).await.unwrap();
        }
        assert_eq!(
            turn_state_of(&orch, "pred-turn").await,
            if held { "running" } else { "yielded" }
        );
        let announced = turn_changes(&emitter).len();

        let record = take_over_run_batch(
            &orch,
            &orch.db.local,
            &batch,
            Condition::McpContinuation { state: mcp_state() },
            None,
        )
        .await
        .unwrap();

        assert_eq!(record.id, batch.id);
        let rows = wait_shape(&orch).await;
        assert_eq!(rows.len(), 1, "the call still has one row: {rows:?}");
        let (id, state, kind, hold, created) = rows.into_iter().next().unwrap();
        assert_eq!(
            (id.as_str(), state.as_str(), kind.as_str(), hold),
            (batch.id.as_str(), "pending", "mcp_continuation", None)
        );
        assert_eq!(
            created, record.created,
            "its age restarts with the condition"
        );
        assert!(created > batch.created);
        assert!(mcp_continuation::load(&orch.db.local, &batch.id)
            .await
            .unwrap()
            .is_some());
        assert_eq!(turn_state_of(&orch, "pred-turn").await, "yielded");
        assert_eq!(
            turn_changes(&emitter).len(),
            announced + usize::from(held),
            "only a held call's turn yields in the takeover (held: {held})"
        );
    }
}
#[tokio::test]
async fn a_takeover_of_a_cancelled_batch_row_writes_nothing() {
    let (orch, base, _) = durable_env().await;
    let batch = run_batch_record(&base, false);
    insert(&orch.db.local, &batch).await.unwrap();
    orch.db
        .local
        .execute(
            "UPDATE agent_waits SET state='cancelled' WHERE id='wait-1'",
            (),
        )
        .await
        .unwrap();

    let Err(error) = take_over_run_batch(
        &orch,
        &orch.db.local,
        &batch,
        Condition::McpContinuation { state: mcp_state() },
        None,
    )
    .await
    else {
        panic!("a cancelled batch row handed its call over");
    };

    assert_eq!(error, SUSPENSION_UNAVAILABLE);
    let rows = wait_shape(&orch).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        (rows[0].1.as_str(), rows[0].2.as_str()),
        ("cancelled", "run_batch"),
        "the cancelled row is untouched"
    );
}
#[test]
fn a_call_with_no_recorded_result_is_left_out_of_the_prompt() {
    let calls = vec![
        parked(Condition::Duration, "tool-1", Some(ELAPSED)),
        parked(Condition::Duration, "tool-2", None),
    ];
    assert_eq!(
        compose_resume_prompt(&calls, ELAPSED, "", usize::MAX),
        ELAPSED
    );
}
#[tokio::test]
async fn the_driver_carries_a_stood_down_siblings_result_too() {
    let (orch, first, _) = durable_env().await;
    let second = sibling_record(&first);
    register_warm(&orch);
    insert(&orch.db.local, &first).await.unwrap();
    insert(&orch.db.local, &second).await.unwrap();
    resolve(&orch, &orch.db.local, &first, ELAPSED, false)
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE agent_waits SET state='resolving',resolution_json=?1 WHERE id='wait-2'",
            (EXITED,),
        )
        .await
        .unwrap();

    let prompt = resume_prompt_for_turn(&orch.db.local, &second, EXITED).await;

    for expected in [ELAPSED, EXITED, "tool-1", "tool-2"] {
        assert!(
            prompt.contains(expected),
            "missing {expected} in:\n{prompt}"
        );
    }
}
#[tokio::test]
async fn an_already_answered_abandoned_row_is_cleared_without_a_second_result() {
    let (orch, record, _) = durable_env().await;
    insert(&orch.db.local, &record).await.unwrap();
    orch.db
        .local
        .execute(
            "UPDATE agent_waits SET state='resolving' WHERE id='wait-1'",
            (),
        )
        .await
        .unwrap();
    store_result_once(&orch, &orch.db.local, &record, ELAPSED)
        .await
        .unwrap();
    reconstruct_session(&orch).await;
    register_warm_for(&orch, "run-2", "session-2");

    suspend(&orch, &orch.db.local, &successor_record(&record))
        .await
        .unwrap();

    assert_eq!(wait_row(&orch, "wait-1").await.0, "cancelled");
    assert_eq!(active_wait_count(&orch).await, 1);
    let results = tool_results(&orch).await;
    assert_eq!(
        results.len(),
        1,
        "an already-answered call must not be answered twice"
    );
    assert!(results[0].1.contains("elapsed"));
}
#[tokio::test]
async fn supersession_cannot_answer_a_call_a_resolver_has_already_claimed() {
    let (orch, record, _) = durable_env().await;
    insert(&orch.db.local, &record).await.unwrap();
    assert!(
        claim_result_delivery(&orch.db.local, "wait-1")
            .await
            .unwrap(),
        "the resolver wins the claim first"
    );
    reconstruct_session(&orch).await;
    register_warm_for(&orch, "run-2", "session-2");

    suspend(&orch, &orch.db.local, &successor_record(&record))
        .await
        .unwrap();

    assert!(
        tool_results(&orch).await.is_empty(),
        "supersession must not answer a call another writer claimed"
    );
    assert_eq!(wait_row(&orch, "wait-1").await.0, "cancelled");
    assert_eq!(active_wait_count(&orch).await, 1);

    append_claimed_result(&orch, &orch.db.local, &record, ELAPSED)
        .await
        .unwrap();
    let results = tool_results(&orch).await;
    assert_eq!(results.len(), 1);
    assert!(results[0].1.contains("elapsed"));
}
#[tokio::test]
async fn a_resolver_cannot_answer_a_call_supersession_already_answered() {
    let (orch, record, _) = durable_env().await;
    insert(&orch.db.local, &record).await.unwrap();
    reconstruct_session(&orch).await;
    register_warm_for(&orch, "run-2", "session-2");
    suspend(&orch, &orch.db.local, &successor_record(&record))
        .await
        .unwrap();
    assert_eq!(tool_results(&orch).await.len(), 1);

    store_result_once(&orch, &orch.db.local, &record, ELAPSED)
        .await
        .unwrap();

    let results = tool_results(&orch).await;
    assert_eq!(results.len(), 1, "one tool use is answered exactly once");
    assert!(results[0].1.contains("abandoned"));
}
#[tokio::test]
async fn a_claim_interrupted_by_a_restart_still_answers_its_call() {
    let (orch, base, _) = durable_env().await;
    register_warm(&orch);
    insert(&orch.db.local, &host_batch_record(&base, true))
        .await
        .unwrap();
    assert!(claim_result_delivery(&orch.db.local, "wait-1")
        .await
        .unwrap());

    reconcile(&orch).await;
    adopted::judge_unheard(&orch).await;

    assert_host_restart_answered_once(&orch).await;
}
#[tokio::test]
async fn a_parked_remote_batch_answered_after_a_restart_is_not_swallowed_by_a_dead_claim() {
    let (orch, base, _) = durable_env().await;
    register_warm(&orch);
    let record = run_batch_record(&base, true);
    insert(&orch.db.local, &record).await.unwrap();
    assert!(claim_result_delivery(&orch.db.local, "wait-1")
        .await
        .unwrap());

    reconcile(&orch).await;
    assert_eq!(wait_state(&orch).await, "pending");
    adopted::deliver_batch_result(
        &orch,
        &orch.db.local,
        "request-1",
        "succeeded",
        "the batch's real result",
    )
    .await;

    assert_eq!(wait_state(&orch).await, "resolved");
    let results = tool_results(&orch).await;
    assert_eq!(
        results.len(),
        1,
        "the dead claim must not swallow the answer"
    );
    assert!(results[0].1.contains("the batch's real result"));
}
#[tokio::test]
async fn a_held_claim_blocks_delivery_until_it_is_reclaimed() {
    let (orch, record, _) = durable_env().await;
    insert(&orch.db.local, &record).await.unwrap();
    assert!(claim_result_delivery(&orch.db.local, "wait-1")
        .await
        .unwrap());

    store_result_once(&orch, &orch.db.local, &record, ELAPSED)
        .await
        .unwrap();
    assert!(
        tool_results(&orch).await.is_empty(),
        "a held claim blocks delivery, which is why a dead writer's claim must be reclaimed"
    );

    reclaim_interrupted_delivery(&orch.db.local, &SuspendedCall::of(&record), None).await;
    store_result_once(&orch, &orch.db.local, &record, ELAPSED)
        .await
        .unwrap();
    assert_eq!(tool_results(&orch).await.len(), 1);
}
async fn resolver_in_flight(orch: &Orchestrator) {
    for (id, sequence) in [("successor-turn", 2), ("other-turn", 3)] {
        orch.db
                .local
                .execute(
                    "INSERT INTO turns (id,session_id,run_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at) VALUES (?1,'session-1','run-1','job-1',?2,'pred-turn','pending','wait_resolved',2,2)",
                    (id, sequence),
                )
                .await
                .unwrap();
    }
    orch.db
        .local
        .execute(
            "UPDATE agent_waits SET state='resolving',resolution_json=?1 WHERE id='wait-1'",
            (ELAPSED,),
        )
        .await
        .unwrap();
}
#[tokio::test]
async fn run_batch_abandonment_keeps_the_batch_until_it_settles() {
    for cause in AbandonCause::ALL {
        let (orch, base, _) = durable_env().await;
        let record = run_batch_record(&base, true);
        insert(&orch.db.local, &record).await.unwrap();
        let call = SuspendedCall::of(&record);

        assert!(mark_abandoned(&orch.db.local, &record.id, cause)
            .await
            .unwrap());
        divert_to_job(&orch, &orch.db.local, &record, "late batch result", true)
            .await
            .unwrap();
        assert_eq!(wait_state(&orch).await, "resolving");
        finish_abandonment(&orch, &orch.db.local, &call, cause)
            .await
            .unwrap();
        finish_abandonment(&orch, &orch.db.local, &call, cause)
            .await
            .unwrap();
        resolve(&orch, &orch.db.local, &record, "late batch result", true)
            .await
            .unwrap();

        assert_eq!(wait_state(&orch).await, "cancelled");
        assert!(wait_resolved_turns(&orch).await.is_empty());
        let results = tool_results(&orch).await;
        assert_eq!(results.len(), 1, "{cause:?}: {results:?}");
        assert!(!results[0].1.contains("late batch result"));
        let detached = detached::load(&orch.db.local, "request-1").await.unwrap();
        match cause {
            AbandonCause::Superseded => {
                assert_eq!(detached.unwrap().state, detached::DetachedState::Running);
            }
            AbandonCause::OperatorCompact => {
                let detached =
                    detached.expect("Compact's cancel is not the batch's death: it keeps the hold");
                assert_eq!(detached.state, detached::DetachedState::Running);
                assert!(detached.holds_branch);
                assert_eq!(detached.reason, COMPACTED_WHILE_RUNNING);
                assert!(results[0].1.contains("operator_compact"));
            }
        }
    }
}
#[test]
fn abandonment_causes_round_trip_through_their_payloads() {
    assert_eq!(
            abandoned_result(AbandonCause::Superseded),
            serde_json::json!({
                "outcome": "abandoned",
                "error": "This call's turn was replaced before its wait finished, so the wait was abandoned. Reissue it if the work still matters."
            })
            .to_string()
        );
    for cause in AbandonCause::ALL {
        let payload = abandoned_result(cause);
        assert!(is_abandonment(Some(&payload)));
        assert_eq!(AbandonCause::of(Some(&payload)), cause);
    }
}
#[tokio::test]
async fn the_resolver_wins_when_it_owns_the_continuation_first() {
    let (orch, record, _) = durable_env().await;
    insert(&orch.db.local, &record).await.unwrap();
    resolver_in_flight(&orch).await;

    assert!(
        claim_continuation(&orch.db.local, "wait-1", "successor-turn")
            .await
            .unwrap(),
        "the resolver wins an unabandoned row"
    );
    assert!(
        !mark_abandoned(&orch.db.local, "wait-1", AbandonCause::Superseded)
            .await
            .unwrap(),
        "abandonment must lose once the resume is owned"
    );
    let (_, resolution, _) = wait_row(&orch, "wait-1").await;
    assert_eq!(resolution.as_deref(), Some(ELAPSED));
}
#[tokio::test]
async fn owning_a_continuation_is_re_entrant_for_its_own_successor() {
    let (orch, record, _) = durable_env().await;
    insert(&orch.db.local, &record).await.unwrap();
    resolver_in_flight(&orch).await;

    assert!(
        claim_continuation(&orch.db.local, "wait-1", "successor-turn")
            .await
            .unwrap()
    );
    assert!(
        claim_continuation(&orch.db.local, "wait-1", "successor-turn")
            .await
            .unwrap(),
        "a replay re-drives the successor it already owns"
    );
    assert!(
        !claim_continuation(&orch.db.local, "wait-1", "other-turn")
            .await
            .unwrap(),
        "but never a foreign successor"
    );
}
#[tokio::test]
async fn a_resolver_overtaken_by_abandonment_stands_down_without_resuming() {
    let (orch, record, _) = durable_env().await;
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);
    orch.db
        .local
        .execute(
            "UPDATE agent_waits SET state='resolving',resolution_json=?1 WHERE id='wait-1'",
            (ELAPSED,),
        )
        .await
        .unwrap();
    assert!(
        mark_abandoned(&orch.db.local, "wait-1", AbandonCause::Superseded)
            .await
            .unwrap()
    );

    resolve(&orch, &orch.db.local, &record, ELAPSED, true)
        .await
        .unwrap();

    assert!(
        wait_resolved_turns(&orch).await.is_empty(),
        "an overtaken resolver must not create a successor"
    );
    assert_eq!(
        orch.process_state.get_current_turn_id("run-1"),
        None,
        "an overtaken resolver must not resume the run"
    );
    assert_eq!(
        turn_state_of(&orch, "pred-turn").await,
        "yielded",
        "the abandoned turn is left where it was"
    );
}
#[tokio::test]
async fn abandonment_delivery_boundary_replay_is_exclusive_and_idempotent() {
    for batch in [false, true] {
        for cause in AbandonCause::ALL {
            for boundary in 0..4 {
                let (orch, base, _) = durable_env().await;
                let record = if batch {
                    run_batch_record(&base, false)
                } else {
                    base
                };
                insert(&orch.db.local, &record).await.unwrap();
                register_warm(&orch);
                resolver_in_flight(&orch).await;
                let seeded_turns = wait_resolved_turns(&orch).await;
                let call = SuspendedCall::of(&record);
                assert!(mark_abandoned(&orch.db.local, &record.id, cause)
                    .await
                    .unwrap());
                let stored = wait_row(&orch, &record.id).await.1;
                assert!(
                    !claim_continuation(&orch.db.local, &record.id, "successor-turn")
                        .await
                        .unwrap()
                );
                match boundary {
                    1 => assert!(claim_result_delivery(&orch.db.local, &record.id)
                        .await
                        .unwrap()),
                    2 | 3 => {
                        deliver_abandonment(&orch, &orch.db.local, &call, cause, None).await;
                        if boundary == 3 {
                            cancel_abandoned(&orch.db.local, &record.id, cause)
                                .await
                                .unwrap();
                        }
                    }
                    _ => {}
                }
                let before = tool_results(&orch).await;
                redrive_resolving(&orch, &orch.db.local, &record, stored.clone(), None).await;
                let after = tool_results(&orch).await;
                assert_eq!(
                    after.len(),
                    1,
                    "batch={batch}, cause={cause:?}, cut={boundary}"
                );
                if !before.is_empty() {
                    assert_eq!(after, before, "recovery must not replace a delivered event");
                }
                assert_eq!(wait_row(&orch, &record.id).await.0, "cancelled");
                assert_eq!(wait_row(&orch, &record.id).await.1, stored);
                assert_eq!(wait_resolved_turns(&orch).await, seeded_turns);
                assert!(
                    !claim_continuation(&orch.db.local, &record.id, "successor-turn")
                        .await
                        .unwrap()
                );
                redrive_resolving(&orch, &orch.db.local, &record, stored, None).await;
                assert_eq!(
                    tool_results(&orch).await,
                    after,
                    "duplicate replay is inert"
                );
            }
        }
    }
}
#[tokio::test]
async fn a_delivered_result_is_never_reclaimed_or_answered_twice() {
    let (orch, record, _) = durable_env().await;
    insert(&orch.db.local, &record).await.unwrap();
    store_result_once(&orch, &orch.db.local, &record, ELAPSED)
        .await
        .unwrap();
    let claimed_at = wait_row(&orch, "wait-1").await.2;
    assert!(claimed_at.is_some());

    reclaim_interrupted_delivery(&orch.db.local, &SuspendedCall::of(&record), None).await;

    assert_eq!(
        wait_row(&orch, "wait-1").await.2,
        claimed_at,
        "a completed delivery keeps its claim"
    );
    store_result_once(&orch, &orch.db.local, &record, ELAPSED)
        .await
        .unwrap();
    assert_eq!(tool_results(&orch).await.len(), 1);
}
#[tokio::test]
async fn a_failed_append_gives_back_its_claim() {
    let (orch, record, _) = durable_env().await;
    insert(&orch.db.local, &record).await.unwrap();
    let unstorable = Record {
        run_id: "missing-run".into(),
        ..record.clone()
    };
    assert!(claim_result_delivery(&orch.db.local, "wait-1")
        .await
        .unwrap());
    assert!(
        append_claimed_result(&orch, &orch.db.local, &unstorable, ELAPSED)
            .await
            .is_err()
    );

    assert_eq!(
        wait_row(&orch, "wait-1").await.2,
        None,
        "a claim is held only by a delivery that landed"
    );
    store_result_once(&orch, &orch.db.local, &record, ELAPSED)
        .await
        .unwrap();
    assert_eq!(tool_results(&orch).await.len(), 1);
}
#[tokio::test]
async fn a_job_stranded_by_a_pre_fix_row_recovers_on_its_next_suspension() {
    let (orch, record, _) = durable_env().await;
    orch.db
            .local
            .execute(
                "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at) VALUES('stranded','job-1','run-1','session-1','pred-turn','tool-0','{\"kind\":\"duration\"}','pending',1)",
                (),
            )
            .await
            .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE turns SET state='completed' WHERE id='pred-turn'",
            (),
        )
        .await
        .unwrap();
    reconstruct_session(&orch).await;
    register_warm_for(&orch, "run-2", "session-2");

    suspend(&orch, &orch.db.local, &successor_record(&record))
        .await
        .unwrap();

    assert_eq!(wait_row(&orch, "stranded").await.0, "cancelled");
    assert_eq!(wait_row(&orch, "wait-2").await.0, "pending");
    assert_eq!(active_wait_count(&orch).await, 1);
}
#[tokio::test]
async fn self_suspend_preserves_pending_wait_while_user_stop_cancels() {
    let (orch, record, _) = durable_env().await;
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);

    cairn_core::internal::orchestrator::lifecycle::suspend_run_for_durable_wait(
        &orch,
        "run-1",
        "owned_wait_suspended",
        cairn_core::internal::agent_process::process::GoalPauseOwner::DurableWait {
            wait_id: record.id.clone(),
        },
    )
    .unwrap();
    assert_eq!(
        wait_state(&orch).await,
        "pending",
        "self-suspend must preserve the pending wait"
    );
    assert!(
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .get("run-1")
            .is_some(),
        "self-suspend keeps the process warm for resume"
    );

    assert!(matches!(
        cairn_core::execution::jobs::admit_codex_goal_turn(
            &orch,
            orch.db.local.clone(),
            "run-1",
            "session-1",
            "job-1",
            "provider-before-stop",
            None,
        )
        .unwrap(),
        cairn_core::execution::jobs::CodexGoalTurnAdmission::Deferred { .. }
    ));

    cairn_core::internal::orchestrator::lifecycle::stop_active_turn_for_run(
        &orch,
        "run-1",
        cairn_core::internal::orchestrator::lifecycle::ExternalStop::Operator,
    );
    assert_eq!(
        wait_state(&orch).await,
        "cancelled",
        "external stop cancels the wait"
    );
    assert!(wait_resolved_turns(&orch).await.is_empty());
    assert_eq!(turn_state_of(&orch, "pred-turn").await, "cancelled");
    assert_eq!(
        orch.db
            .local
            .query_opt_text(
                "SELECT end_reason FROM turns WHERE id = ?1",
                ("pred-turn".to_string(),),
            )
            .await
            .unwrap()
            .as_deref(),
        Some("user_stop")
    );
}
use cairn_core::messages::delivery::{nudge_job_for_urgency, Hold, NudgeOutcome};
use cairn_core::messages::queued::DeliveryUrgency;
#[tokio::test]
async fn an_escalated_direct_ends_terminal_and_checks_parks_and_their_triggers_stand_down() {
    let parks = [
        (
            Condition::Terminal {
                uri: "cairn://p/prj/1/1/builder/terminal/tests".into(),
                slug: "tests".into(),
                owner: None,
                on: TerminalWaitEvent::Exit,
                phrase: None,
            },
            "waitFor: terminal tests exit",
        ),
        (
            Condition::Checks {
                uri: "cairn://p/prj/1/1/reviewer/checks".into(),
                job_id: "job-other".into(),
                suite: Some("rust-tests".into()),
                own: false,
            },
            "waitFor: checks verdict rust-tests",
        ),
    ];
    for (condition, label) in parks {
        let (orch, base, _) = durable_env().await;
        let record = Record {
            condition,
            deadline: None,
            ..base
        };
        insert(&orch.db.local, &record).await.unwrap();
        register_warm(&orch);
        seed_direct(&orch, "interrupt").await;

        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Interrupt).unwrap(),
            NudgeOutcome::SupersededWait {
                labels: vec![label.into()]
            }
        );
        await_wait_state(&orch, "wait-1", "resolved").await;

        let stood_down = tokio::time::timeout(
            Duration::from_secs(5),
            owned_wait::trigger(orch.clone(), orch.db.local.clone(), record.clone()),
        )
        .await
        .unwrap_or_else(|_| panic!("{label}: the trigger kept polling a resolved row"));
        assert_eq!(
            stood_down.unwrap_err(),
            "this wait was settled by another resolver",
            "{label}"
        );

        drive_resolution(&orch, &orch.db.local, &record, EXITED, false).await;
        assert_eq!(wait_resolved_turns(&orch).await.len(), 1, "{label}");
        assert_eq!(tool_result_count(&orch).await, 1, "{label}");
        assert_eq!(wait_state(&orch).await, "resolved", "{label}");
    }
}
#[tokio::test]
async fn a_queued_direct_to_a_waitfor_park_is_held_and_names_the_steer() {
    let (orch, base, _) = durable_env().await;
    let wait = ten_minute_wait(base);
    insert(&orch.db.local, &wait).await.unwrap();
    register_warm(&orch);
    seed_direct(&orch, "queue").await;

    let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap();
    let NudgeOutcome::Held(hold) = outcome else {
        panic!("a queued message must not end a wait: {outcome:?}");
    };
    assert!(
        hold.render().contains("a steered message reaches it now"),
        "{}",
        hold.render()
    );
    assert_eq!(
        hold,
        Hold::Wait {
            labels: vec!["waitFor: duration".into()],
            supersedable: true,
            notes: Vec::new(),
            since: Some(wait.created.div_euclid(1000)),
            bound: Some(cairn_core::messages::delivery::WaitBound {
                kind: cairn_core::messages::delivery::WaitBoundKind::Until,
                at: wait.deadline.unwrap().div_euclid(1000),
            }),
        }
    );
    assert_eq!(wait_state(&orch).await, "pending");
    assert!(wait_resolved_turns(&orch).await.is_empty());
    assert!(!direct_push_delivered(&orch).await);
}
const CHECK_SETTLED: &str = "[Check request settled] `rust-lint` on `abc123` — passed.";

async fn resolution(orch: &Orchestrator) -> serde_json::Value {
    let stored = wait_row(orch, "wait-1")
        .await
        .1
        .expect("the wait was answered");
    serde_json::from_str(&stored).unwrap()
}

async fn resume_cause(orch: &Orchestrator) -> String {
    orch.db
        .local
        .query_one(
            "SELECT resume_cause FROM agent_waits WHERE id='wait-1'",
            (),
            |r| r.text(0),
        )
        .await
        .unwrap()
}

async fn eventually_delivered(orch: &Orchestrator, sql: &str) {
    for _ in 0..200 {
        if orch
            .db
            .local
            .query_opt_text(sql, ())
            .await
            .unwrap()
            .is_some()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("never delivered: {sql}");
}

#[tokio::test]
async fn a_system_direct_ends_a_parked_duration_and_reaches_its_successor() {
    let (orch, base, _) = durable_env().await;
    let wait = ten_minute_wait(base);
    insert(&orch.db.local, &wait).await.unwrap();
    register_warm(&orch);
    seed_system_direct(
        &orch,
        "chk-1",
        cairn_core::internal::orchestrator::attention_push::Wake::Wake,
        CHECK_SETTLED,
    )
    .await;

    assert_eq!(
        nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap(),
        NudgeOutcome::SupersededWait {
            labels: vec!["waitFor: duration".into()]
        }
    );
    eventually_resolved_turns(&orch, 1).await;
    let answer = resolution(&orch).await;
    assert_eq!(answer["outcome"], "superseded_by_notice");
    assert_eq!(answer["notice"], CHECK_SETTLED);
    assert!(answer["elapsedMs"].is_i64() && answer["deadlineMs"].is_i64());
    assert_eq!(resume_cause(&orch).await, "system");
    assert_eq!(tool_result_count(&orch).await, 1);
    eventually_delivered(
            &orch,
            "SELECT 'delivered' FROM attention_pushes WHERE key='direct:chk-1' AND delivered_event_id IS NOT NULL",
        )
        .await;

    drive_resolution(&orch, &orch.db.local, &wait, ELAPSED, false).await;
    assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
    assert_eq!(tool_result_count(&orch).await, 1);
}

#[tokio::test]
async fn an_owed_batch_result_ends_a_parked_duration() {
    let (orch, base, _) = durable_env().await;
    insert(&orch.db.local, &ten_minute_wait(base))
        .await
        .unwrap();
    register_warm(&orch);
    let now = chrono::Utc::now().timestamp();
    orch.db
            .local
            .write(|c| {
                Box::pin(async move {
                    cairn_core::messages::side_channel::queue_owed_notice(
                        c,
                        "notice-1",
                        "job-1",
                        cairn_core::internal::orchestrator::wakes::SOURCE_KIND_RUN_BATCH,
                        "request-9",
                        "Batch `cargo test` finished: passed. Its output is at cairn:~/batches/request-9.",
                        now,
                    )
                    .await
                })
            })
            .await
            .unwrap();

    assert_eq!(
        nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap(),
        NudgeOutcome::SupersededWait {
            labels: vec!["waitFor: duration".into()]
        }
    );
    eventually_resolved_turns(&orch, 1).await;
    assert_eq!(
        resolution(&orch).await["notice"],
        "Batch `cargo test` finished: passed."
    );
    eventually_delivered(
        &orch,
        "SELECT 'delivered' FROM suppressed_wakes WHERE id='notice-1' AND delivered_at IS NOT NULL",
    )
    .await;
}

#[tokio::test]
async fn a_keyed_push_without_a_message_ends_a_parked_duration() {
    for key in ["tasks:anchor-1:wait", "turn-checks:job-1"] {
        let (orch, base, _) = durable_env().await;
        insert(&orch.db.local, &ten_minute_wait(base))
            .await
            .unwrap();
        register_warm(&orch);
        seed_push(
            &orch,
            key,
            cairn_core::internal::orchestrator::attention_push::Wake::Wake,
        )
        .await;
        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
            NudgeOutcome::SupersededWait {
                labels: vec!["waitFor: duration".into()]
            },
            "{key}"
        );
        eventually_resolved_turns(&orch, 1).await;
        assert_eq!(resolution(&orch).await["notice"], key);
    }
}

#[tokio::test]
async fn a_passive_notice_leaves_a_parked_duration_held() {
    let (orch, base, _) = durable_env().await;
    insert(&orch.db.local, &ten_minute_wait(base))
        .await
        .unwrap();
    register_warm(&orch);
    let passive = cairn_core::internal::orchestrator::attention_push::Wake::Passive;
    for key in [
        "queue-placement:job-1",
        "catchup:job-1",
        "tasks:anchor-1:wait",
    ] {
        seed_push(&orch, key, passive).await;
    }
    seed_system_direct(&orch, "chk-1", passive, CHECK_SETTLED).await;

    let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap();
    assert!(matches!(outcome, NudgeOutcome::Held(_)), "{outcome:?}");
    assert_eq!(wait_state(&orch).await, "pending");
    assert!(wait_resolved_turns(&orch).await.is_empty());
}

#[tokio::test]
async fn a_steered_message_outranks_a_notice_at_a_parked_duration() {
    let (orch, base, _) = durable_env().await;
    insert(&orch.db.local, &ten_minute_wait(base))
        .await
        .unwrap();
    register_warm(&orch);
    seed_system_direct(
        &orch,
        "chk-1",
        cairn_core::internal::orchestrator::attention_push::Wake::Wake,
        CHECK_SETTLED,
    )
    .await;
    seed_direct(&orch, "steer").await;
    assert_eq!(
        nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
        NudgeOutcome::SupersededWait {
            labels: vec!["waitFor: duration".into()]
        }
    );
    eventually_resolved_turns(&orch, 1).await;
    assert_eq!(resolution(&orch).await["outcome"], "superseded_by_message");
    assert_eq!(resume_cause(&orch).await, "addressed");
}

#[tokio::test]
async fn a_notice_holds_for_a_park_on_anything_but_durations() {
    let terminal = Condition::Terminal {
        uri: "cairn://p/prj/1/1/builder/terminal/tests".into(),
        slug: "tests".into(),
        owner: None,
        on: TerminalWaitEvent::Exit,
        phrase: None,
    };
    let checks = Condition::Checks {
        uri: "cairn://p/prj/1/1/reviewer/checks".into(),
        job_id: "job-other".into(),
        suite: Some("rust-tests".into()),
        own: false,
    };
    let batch = run_batch_condition(false, Some("cargo test"));
    let parks: [(Option<Condition>, Condition); 4] = [
        (Some(Condition::Duration), terminal),
        (None, checks),
        (None, batch.clone()),
        (Some(Condition::Duration), batch),
    ];
    for (duration, other) in parks {
        let (orch, base, _) = durable_env().await;
        let mut parked = 1;
        if duration.is_some() {
            insert(&orch.db.local, &ten_minute_wait(base.clone()))
                .await
                .unwrap();
            parked += 1;
        }
        let other = Record {
            condition: other,
            deadline: None,
            ..sibling_record(&base)
        };
        insert(&orch.db.local, &other).await.unwrap();
        register_warm(&orch);
        seed_system_direct(
            &orch,
            "chk-1",
            cairn_core::internal::orchestrator::attention_push::Wake::Wake,
            CHECK_SETTLED,
        )
        .await;
        let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap();
        assert!(
            matches!(outcome, NudgeOutcome::Held(_)),
            "{}: {outcome:?}",
            other.condition.label()
        );
        assert_eq!(active_wait_count(&orch).await, parked, "nothing was ended");
    }
}

#[tokio::test]
async fn a_notice_holds_a_parked_duration_beside_a_call_still_in_flight() {
    let (orch, base, _) = durable_env().await;
    insert(&orch.db.local, &ten_minute_wait(base))
        .await
        .unwrap();
    register_warm(&orch);
    orch.db
            .local
            .execute(
                "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES('ev-calls','run-1','session-1','pred-turn',1,1,'assistant',?1,1)",
                (serde_json::json!({"eventType": "assistant", "isError": false, "toolUses": [
                    {"id": "tool-1", "name": "mcp__cairn__run", "input": {}},
                    {"id": "tool-2", "name": "mcp__cairn__run", "input": {}}
                ]})
                .to_string(),),
            )
            .await
            .unwrap();
    seed_system_direct(
        &orch,
        "chk-1",
        cairn_core::internal::orchestrator::attention_push::Wake::Wake,
        CHECK_SETTLED,
    )
    .await;
    let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap();
    assert!(matches!(outcome, NudgeOutcome::Held(_)), "{outcome:?}");
    assert_eq!(wait_state(&orch).await, "pending");
    assert!(wait_resolved_turns(&orch).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timer_and_a_notice_racing_leave_one_answer_and_one_successor() {
    let (orch, base, _) = durable_env().await;
    let wait = ten_minute_wait(base);
    insert(&orch.db.local, &wait).await.unwrap();
    register_warm(&orch);
    seed_system_direct(
        &orch,
        "chk-1",
        cairn_core::internal::orchestrator::attention_push::Wake::Wake,
        CHECK_SETTLED,
    )
    .await;
    let timer = cairn_common::task::spawn({
        let (orch, wait) = (orch.clone(), wait.clone());
        async move {
            drive_resolution(&orch, &orch.db.local, &wait, ELAPSED, false).await;
        }
    });
    let notice = tokio::task::spawn_blocking({
        let orch = orch.clone();
        move || nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue)
    });
    timer.await.unwrap();
    notice.await.unwrap().unwrap();

    eventually_resolved_turns(&orch, 1).await;
    assert_eq!(tool_result_count(&orch).await, 1, "one answer");
    let outcome = resolution(&orch).await["outcome"].clone();
    assert!(
        outcome == "elapsed" || outcome == "superseded_by_notice",
        "{outcome}"
    );
    eventually_delivered(
            &orch,
            "SELECT 'delivered' FROM attention_pushes WHERE key='direct:chk-1' AND delivered_event_id IS NOT NULL",
        )
        .await;
}

async fn notice_claims_under_a_held_guard() -> (Orchestrator, Record, ResolverGuard) {
    let (orch, base, _) = durable_env().await;
    let wait = ten_minute_wait(base);
    insert(&orch.db.local, &wait).await.unwrap();
    register_warm(&orch);
    seed_system_direct(
        &orch,
        "chk-1",
        cairn_core::internal::orchestrator::attention_push::Wake::Wake,
        CHECK_SETTLED,
    )
    .await;
    let holder = claim_resolver(&orch, &wait.id).unwrap();
    assert_eq!(
        nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap(),
        NudgeOutcome::SupersededWait {
            labels: vec!["waitFor: duration".into()]
        }
    );
    // WHY: on the current-thread runtime one yield polls the notice's spawned drive, which reaches
    // the held guard before its first await.
    tokio::task::yield_now().await;
    assert_eq!(wait_state(&orch).await, "resolving");
    (orch, wait, holder)
}

async fn assert_the_notice_answered_once(orch: &Orchestrator) {
    eventually_resolved_turns(orch, 1).await;
    assert_eq!(tool_result_count(orch).await, 1, "one answer");
    assert_eq!(resolution(orch).await["outcome"], "superseded_by_notice");
    assert_eq!(resume_cause(orch).await, "system");
    assert_eq!(wait_state(orch).await, "resolved");
}

#[tokio::test]
async fn a_notice_that_claims_under_a_timers_guard_drives_once_the_timer_stands_down() {
    let (orch, wait, timer) = notice_claims_under_a_held_guard().await;
    resolve(&orch, &orch.db.local, &wait, ELAPSED, false)
        .await
        .unwrap();
    assert_eq!(wait_state(&orch).await, "resolving", "the timer stood down");
    assert_eq!(tool_result_count(&orch).await, 0);
    drop(timer);
    assert_the_notice_answered_once(&orch).await;
}

#[tokio::test]
async fn a_claimed_wait_is_driven_when_the_guards_holder_leaves_without_driving() {
    let (orch, _, holder) = notice_claims_under_a_held_guard().await;
    drop(holder);
    assert_the_notice_answered_once(&orch).await;
}

#[tokio::test]
async fn a_drive_that_waited_for_the_guard_adds_nothing_to_a_finished_wait() {
    let (orch, wait, holder) = notice_claims_under_a_held_guard().await;
    let waiting = cairn_common::task::spawn({
        let (orch, wait) = (orch.clone(), wait.clone());
        async move { drive_resolution(&orch, &orch.db.local, &wait, ELAPSED, true).await }
    });
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished(), "it waits for the guard");
    resolve(&orch, &orch.db.local, &wait, ELAPSED, true)
        .await
        .unwrap();
    drop(holder);
    tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .expect("the released guard wakes the waiting drive")
        .unwrap();
    assert_the_notice_answered_once(&orch).await;
}

#[tokio::test]
async fn a_notice_resumes_a_codex_duration_park_with_its_goal_reactivated() {
    let (orch, batch, requests, goal_status) = owned_goal_env().await;
    let record = Record {
        condition: Condition::Duration,
        deadline: Some(chrono::Utc::now().timestamp_millis() + 600_000),
        ..batch
    };
    assert!(
        suspend(&orch, &orch.db.local, &record)
            .await
            .unwrap()
            .parked()
            .await
    );
    orch.process_state.set_current_turn_id("run-1", None);
    let parked_row = orch
            .db
            .local
            .query_one(
                "SELECT state || '/' || COALESCE(hold,'-') || '/' || predecessor_turn_id FROM agent_waits",
                (),
                |r| r.text(0),
            )
            .await
            .unwrap();
    assert_eq!(parked_row, "pending/-/pred-turn", "the duration is parked");
    assert!(!orch.park_slots.armed("run-1"), "the park has landed");
    seed_system_direct(
        &orch,
        "chk-1",
        cairn_core::internal::orchestrator::attention_push::Wake::Wake,
        CHECK_SETTLED,
    )
    .await;
    let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap();
    let rows = orch
            .db
            .local
            .query_all(
                "SELECT state || '/' || COALESCE(hold,'-') || '/' || COALESCE(resolution_json,'-') FROM agent_waits",
                (),
                |r| r.text(0),
            )
            .await
            .unwrap();
    assert_eq!(
        outcome,
        NudgeOutcome::SupersededWait {
            labels: vec!["waitFor: duration".into()]
        },
        "waits after the nudge: {rows:?}; current turn {:?}",
        orch.process_state.get_current_turn_id("run-1")
    );
    let mut prompts = Vec::new();
    for _ in 0..400 {
        prompts = owned_prompts(&requests);
        if !prompts.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(prompts.len(), 1, "one successor");
    assert!(
        prompts[0].contains("superseded_by_notice"),
        "{}",
        prompts[0]
    );
    assert!(
        prompts[0].contains("[Check request settled]"),
        "{}",
        prompts[0]
    );
    assert_eq!(owned_active_requests(&requests), 1);
    assert_eq!(*goal_status.lock().unwrap(), "active");
    let events = owned_event_data(&orch, "system:codex_goal_reactivated").await;
    assert_eq!(events.len(), 1, "{events:?}");
    assert!(events[0].contains("durable_wait"), "{events:?}");
}

#[tokio::test]
async fn a_notice_older_than_the_parked_turn_does_not_end_it() {
    let (orch, base, _) = durable_env().await;
    insert(&orch.db.local, &ten_minute_wait(base))
        .await
        .unwrap();
    register_warm(&orch);
    seed_system_direct(
        &orch,
        "chk-1",
        cairn_core::internal::orchestrator::attention_push::Wake::Wake,
        CHECK_SETTLED,
    )
    .await;
    orch.db
        .local
        .execute(
            "UPDATE turns SET created_at = ?1 WHERE id = 'pred-turn'",
            (chrono::Utc::now().timestamp() + 60,),
        )
        .await
        .unwrap();
    let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap();
    assert!(matches!(outcome, NudgeOutcome::Held(_)), "{outcome:?}");
    assert_eq!(wait_state(&orch).await, "pending");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_notice_during_the_handoff_ends_the_park_once_it_lands() {
    let (orch, base, _) = durable_env().await;
    insert(&orch.db.local, &ten_minute_wait(base))
        .await
        .unwrap();
    register_warm(&orch);
    orch.process_state
        .set_current_turn_id("run-1", Some("pred-turn"));
    seed_system_direct(
        &orch,
        "chk-1",
        cairn_core::internal::orchestrator::attention_push::Wake::Wake,
        CHECK_SETTLED,
    )
    .await;
    let held = {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue)
        })
        .await
        .unwrap()
        .unwrap()
    };
    assert!(
        !matches!(held, NudgeOutcome::SupersededWait { .. }),
        "{held:?}"
    );
    assert_eq!(wait_state(&orch).await, "pending");

    orch.process_state.set_current_turn_id("run-1", None);
    {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            cairn_core::messages::delivery::steer_park_for_waiting_wake(&orch, "run-1")
        })
        .await
        .unwrap();
    }
    eventually_resolved_turns(&orch, 1).await;
    assert_eq!(resolution(&orch).await["outcome"], "superseded_by_notice");
}

#[tokio::test]
async fn a_steered_direct_sets_aside_waits_and_run_batches_and_holds_for_an_mcp_continuation() {
    let batch_of = |base: &Record| Record {
        condition: run_batch_condition(false, Some("cargo test")),
        deadline: None,
        ..base.clone()
    };
    let (orch, base, _) = durable_env().await;
    insert(&orch.db.local, &ten_minute_wait(base.clone()))
        .await
        .unwrap();
    insert(&orch.db.local, &batch_of(&sibling_record(&base)))
        .await
        .unwrap();
    register_warm(&orch);
    seed_direct(&orch, "steer").await;
    assert_eq!(
        nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
        NudgeOutcome::SupersededWait {
            labels: vec!["waitFor: duration".into(), "run: cargo test".into()]
        }
    );
    eventually_resolved_turns(&orch, 1).await;
    assert_eq!(tool_result_count(&orch).await, 2, "each call answered once");
    assert_eq!(active_wait_count(&orch).await, 0);

    let (orch, base, _) = durable_env().await;
    let host = Record {
        condition: Condition::RunBatch {
            request_id: "request-1".into(),
            commits: false,
            label: Some("slow".into()),
            host: true,
            identity: None,
            verdict_only: false,
            settlement: None,
            bound: None,
        },
        deadline: None,
        ..base
    };
    insert(&orch.db.local, &host).await.unwrap();
    register_warm(&orch);
    seed_direct(&orch, "interrupt").await;
    assert_eq!(
        nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Interrupt).unwrap(),
        NudgeOutcome::SupersededWait {
            labels: vec!["run: slow".into()]
        }
    );
    eventually_resolved_turns(&orch, 1).await;
    let detached = detached::load(&orch.db.local, "request-1")
        .await
        .unwrap()
        .expect("the host batch runs on under a detached row");
    assert_eq!(detached.state, detached::DetachedState::Running);
    assert!(!detached.holds_branch, "a host batch holds no branch");

    let (orch, base, _) = durable_env().await;
    insert(&orch.db.local, &ten_minute_wait(base.clone()))
        .await
        .unwrap();
    let continuation = Record {
        condition: Condition::McpContinuation { state: mcp_state() },
        deadline: None,
        ..sibling_record(&base)
    };
    insert(&orch.db.local, &continuation).await.unwrap();
    register_warm(&orch);
    seed_direct(&orch, "steer").await;
    let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap();
    assert!(
        matches!(
            &outcome,
            NudgeOutcome::Held(Hold::Wait {
                supersedable: false,
                ..
            })
        ),
        "{outcome:?}"
    );
    assert_eq!(active_wait_count(&orch).await, 2, "nothing was ended");
}
async fn eventually_resolved_turns(orch: &Orchestrator, expected: usize) {
    for _ in 0..200 {
        if wait_resolved_turns(orch).await.len() == expected && active_wait_count(orch).await == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!(
        "expected {expected} resumed turn(s), found {:?}",
        wait_resolved_turns(orch).await
    );
}
#[tokio::test]
async fn mcp_task_working_input_and_terminal_outcomes_are_driven_without_an_executor() {
    let (orch, mut record, _) = durable_env().await;
    let gateway = Arc::new(FakeMcpGateway::default());
    gateway.task_outcomes.lock().unwrap().extend([
        Ok(McpTaskOutcome::Working {
            poll_interval_ms: Some(1),
        }),
        Ok(McpTaskOutcome::InputRequired {
            input_requests: serde_json::json!([{"id":"choice"}]),
        }),
        Ok(McpTaskOutcome::Complete(McpToolCallResult::from_text(
            "task done",
        ))),
    ]);
    assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());
    let mut state = mcp_state();
    mcp_continuation::set_task(
        &mut state,
        "task-1".into(),
        1,
        chrono::Utc::now().timestamp_millis() - 100,
        Some(30_000),
    );
    record.condition = Condition::McpContinuation { state };
    record.deadline = None;
    insert(&orch.db.local, &record).await.unwrap();

    let driver = cairn_common::task::spawn(drive_mcp_until_terminal(
        orch.clone(),
        orch.db.local.clone(),
        record,
    ));
    answer_latest_prompt(&orch, serde_json::json!({"choice":"a"})).await;
    let result = driver.await.unwrap();
    assert!(result.contains("task done"), "{result}");
    assert_eq!(gateway.updates.lock().unwrap()[0].0, "task-1");
}

fn scripted_durable_wait_stdin_for_test(
    thread_id: &str,
    provider_turn_id: &str,
) -> ScriptedStdinFixture {
    let goal = |status: &str| {
        serde_json::json!({
            "result": { "goal": {
                "threadId": thread_id,
                "objective": "finish assigned issue",
                "status": status,
                "tokenBudget": null,
                "tokensUsed": 0,
                "timeUsedSeconds": 0,
                "createdAt": 1,
                "updatedAt": 2
            }}
        })
    };
    let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let client = std::sync::Arc::new(
        cairn_models::codex::app_server::AppServerClient::for_test_scripted(
            vec![
                Ok(goal("active")),
                Ok(goal("paused")),
                Ok(goal("paused")),
                Ok(goal("paused")),
                Ok(serde_json::Value::Null),
                Ok(goal("paused")),
                Ok(goal("active")),
                Ok(serde_json::json!({
                    "result": { "turn": { "id": "provider-wait-resolved" } }
                })),
            ],
            requests.clone(),
        ),
    );
    let current_turn_id =
        std::sync::Arc::new(std::sync::Mutex::new(Some(provider_turn_id.to_string())));
    let stdin = cairn_models::session::codex::CodexControl::new(
        client,
        thread_id.to_string(),
        "/tmp/project".to_string(),
        None,
        None,
        None,
        current_turn_id.clone(),
    );
    (Box::new(stdin), requests, current_turn_id)
}

fn scripted_durable_wait_rollback_stdin_for_test(
    thread_id: &str,
    provider_turn_id: &str,
) -> ScriptedStdinFixture {
    let goal = |status: &str| {
        serde_json::json!({
            "result": { "goal": {
                "threadId": thread_id,
                "objective": "finish assigned issue",
                "status": status,
                "tokenBudget": null,
                "tokensUsed": 0,
                "timeUsedSeconds": 0,
                "createdAt": 1,
                "updatedAt": 2
            }}
        })
    };
    let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let client = std::sync::Arc::new(
        cairn_models::codex::app_server::AppServerClient::for_test_scripted(
            vec![
                Ok(goal("active")),
                Ok(goal("paused")),
                Ok(goal("paused")),
                Ok(goal("active")),
            ],
            requests.clone(),
        ),
    );
    let current_turn_id =
        std::sync::Arc::new(std::sync::Mutex::new(Some(provider_turn_id.to_string())));
    let stdin = cairn_models::session::codex::CodexControl::new(
        client,
        thread_id.to_string(),
        "/tmp/project".to_string(),
        None,
        None,
        None,
        current_turn_id.clone(),
    );
    (Box::new(stdin), requests, current_turn_id)
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_that_never_starts_its_turn_ends_visibly_and_keeps_the_result() {
    let (mut orch, base, _) = durable_env().await;
    orch.boot_at = 1;
    let record = Record {
        id: "wait-never-starts".into(),
        ..base
    };
    insert(&orch.db.local, &record).await.unwrap();
    orch.db
        .local
        .execute_script(
            "UPDATE runs SET status='exited' WHERE id='run-1';
             UPDATE jobs SET agent_config_id='no-such-agent' WHERE id='job-1';",
        )
        .await
        .unwrap();
    let redrive = || redrive_resolving(&orch, &orch.db.local, &record, Some(ELAPSED.into()), None);

    set_resolving(&orch, &record.id, ELAPSED, STALE).await;
    redrive().await;
    let turns = wait_resolved_turns(&orch).await;
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0].1, "pending", "a short outage is still retried");
    assert_eq!(wait_row(&orch, &record.id).await.0, "resolving");

    set_resolving(&orch, &record.id, ELAPSED, Duration::from_secs(3600)).await;
    redrive().await;
    assert_eq!(
        wait_resolved_turns(&orch).await,
        vec![(turns[0].0.clone(), "failed".to_string())]
    );
    assert_eq!(wait_row(&orch, &record.id).await.0, "resolved");
    assert_eq!(open_failures(&orch).await, 1);
    let kept = refused_results(&orch).await;
    assert_eq!(kept.len(), 1);
    assert!(kept[0].0.contains("elapsedMs"), "{}", kept[0].0);
    assert_eq!(
        sweep_stuck_resolutions(&orch).await,
        SweepOutcome::default()
    );
}
