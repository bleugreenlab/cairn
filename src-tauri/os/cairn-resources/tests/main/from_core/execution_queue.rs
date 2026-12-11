//! Moved from cairn-core `execution/queue_tests.rs`.

use cairn_core::internal::execution::queue::testing::*;
use cairn_core::internal::execution::queue::*;
use cairn_core::internal::storage::LocalDb;
use cairn_core::internal::storage::RowExt;
use std::collections::{HashMap, HashSet};

/// Drive a seeded random sequence of production writes over a few executions
/// and check the stored activity against the read-time rule after every one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stored_activity_tracks_the_rule_through_a_random_sequence_of_writes() {
    use cairn_core::internal::mcp::handlers::durable_suspend;
    use cairn_core::models::{JobStatus, TurnStartReason, TurnState, TurnYieldReason};

    let orch = cairn_resources::testing::test_orchestrator(
        cairn_core::internal::storage::migrated_test_db("run-queue-sequence.db").await,
    );
    let db = orch.db.local.clone();
    let emitter = orch.services.emitter.clone();
    seed_project(&db).await;
    let executions = ["e0", "e1", "e2"];
    let mut jobs = Vec::new();
    for (n, execution) in executions.iter().enumerate() {
        seed_execution(&db, n, execution).await;
        for k in 0..2 {
            let job = format!("{execution}-j{k}");
            seed_job(&db, execution, &job, "running").await;
            cairn_workflow::turns::create_initial_turn(
                &db,
                &format!("t-{job}-0"),
                &format!("s-{job}"),
                &job,
                emitter.as_ref(),
            )
            .await
            .unwrap();
            let kind = if k == 0 { "checks" } else { "operator_request" };
            db.execute_script(format!(
                "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind)
                   VALUES('w-{job}','{job}','r-{job}','s-{job}','t-{job}-0','call-{job}','{{\"kind\":\"{kind}\"}}','pending',1,'{kind}');"
            ))
            .await
            .unwrap();
            seed_stored_status(&db).await;
            jobs.push((execution.to_string(), job));
        }
    }
    for execution in executions {
        assert_eq!(stored(&db, execution).await, oracle(&db, execution).await);
    }

    let mut seed: u64 = 0x7675_5eed;
    let mut next = move |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n
    };
    let mut attempts: HashMap<String, String> = HashMap::new();
    let mut turns = 0;
    for step in 0..240 {
        let (_, job) = jobs[next(jobs.len() as u64) as usize].clone();
        let action = next(9);
        let (run, session) = (format!("r-{job}"), format!("s-{job}"));
        let head = db
            .query_opt(
                "SELECT t.id, t.state FROM jobs j JOIN turns t ON t.id = j.current_turn_id WHERE j.id = ?1",
                (job.clone(),),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        let now = 1_000 + step as i64;
        match action {
            0 => {
                let from: JobStatus = db
                    .query_opt_text("SELECT status FROM jobs WHERE id = ?1", (job.clone(),))
                    .await
                    .unwrap()
                    .unwrap()
                    .parse()
                    .unwrap();
                let to = [
                    JobStatus::Pending,
                    JobStatus::Running,
                    JobStatus::Complete,
                    JobStatus::Idle,
                    JobStatus::Cancelled,
                ][next(5) as usize]
                    .clone();
                let job = job.clone();
                db.write(move |conn| {
                    let (job, from, to) = (job.clone(), from.clone(), to.clone());
                    Box::pin(async move {
                        cairn_workflow::advancement::recompute::write_job_status(
                            conn, &job, &from, &to,
                        )
                        .await
                    })
                })
                .await
                .unwrap();
            }
            1 => {
                if let Some((head, state)) = &head {
                    let state: TurnState = state.parse().unwrap();
                    if state.is_terminal() {
                        turns += 1;
                        let _ = cairn_workflow::turns::create_successor_turn(
                            &db,
                            &format!("t-{job}-{turns}"),
                            &session,
                            &job,
                            head,
                            TurnStartReason::FollowUp,
                            emitter.as_ref(),
                        )
                        .await;
                    }
                }
            }
            2 => {
                if let Some((head, _)) = &head {
                    let _ = cairn_workflow::transitions::turn::start_turn(
                        &db,
                        head,
                        &run,
                        emitter.as_ref(),
                    )
                    .await;
                }
            }
            3 => {
                if let Some((head, _)) = &head {
                    if next(2) == 0 {
                        let _ = cairn_workflow::transitions::turn::apply_turn_outcome(
                            &db,
                            head,
                            TurnState::Complete,
                            None,
                            emitter.as_ref(),
                        )
                        .await;
                    } else {
                        let head = head.clone();
                        db.write(move |conn| {
                            let head = head.clone();
                            Box::pin(async move {
                                cairn_workflow::transitions::turn::yield_running_turn_conn(
                                    conn,
                                    &head,
                                    TurnYieldReason::Wait,
                                    now,
                                )
                                .await
                                .map(drop)
                            })
                        })
                        .await
                        .unwrap();
                    }
                }
            }
            4 => {
                if next(2) == 0 {
                    let _ = cairn_core::internal::orchestrator::wakes::arm_queue_hold(
                        &db,
                        &job,
                        cairn_core::internal::orchestrator::wakes::HoldKind::Launch,
                        None,
                        now,
                    )
                    .await;
                } else {
                    cairn_core::internal::orchestrator::wakes::cancel_provider_limit_holds_for_job(
                        &db, &job,
                    )
                    .await
                    .unwrap();
                }
            }
            5 => {
                let (run, call, which) = (run.clone(), format!("call-{job}"), next(3));
                db.write(move |conn| {
                    let (run, call) = (run.clone(), call.clone());
                    Box::pin(async move {
                        match which {
                            0 => durable_suspend::relinquish_to_inner_wait(conn, &run, &call)
                                .await
                                .map(drop),
                            1 => durable_suspend::reclaim_from_inner_wait(conn, &run, &call)
                                .await
                                .map(drop),
                            _ => {
                                durable_suspend::cancel_run_waits_conn(conn, &run, "test", now)
                                    .await
                            }
                        }
                    })
                })
                .await
                .unwrap();
            }
            _ => {
                let key = job.clone();
                let (orch, job, current) = (orch.clone(), job.clone(), attempts.get(&job).cloned());
                let which = next(4);
                let requested = tokio::task::spawn_blocking(move || {
                    use cairn_core::internal::execution::checks_turn_end as attempt;
                    match (current, which) {
                        (None, _) | (_, 0) => attempt::request_turn_end_attempt(&orch, &job).ok(),
                        (Some(id), 1) => {
                            let _ = attempt::abandon_turn_end_attempt(&orch, &job, &id, "test");
                            None
                        }
                        (Some(id), _) => {
                            let state =
                                ["claimed", "runtime_started", "completed", "failed"][step % 4];
                            let _ =
                                attempt::transition_turn_end_attempt(&orch, &job, &id, state, None);
                            None
                        }
                    }
                })
                .await
                .unwrap();
                if let Some(id) = requested {
                    attempts.insert(key, id);
                }
            }
        }
        for execution in executions {
            let context = format!("step {step}: action {action} on {job}");
            assert_eq!(
                stored(&db, execution).await,
                oracle(&db, execution).await,
                "{context}"
            );
            assert_job_facts(&db, execution, &context).await;
        }
    }
}

/// A parent that an earlier build held behind the queue the moment its last
/// task settled (a queue resume hold resting on its `dependency_unblock`
/// marker) keeps the seat its place gives it, so the next settle releases its
/// held resume ahead of wanting work below it; it never reads as queued.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settle_seats_a_parent_held_behind_the_queue_on_its_unblock_marker() {
    let orch = cairn_resources::testing::test_orchestrator(
        cairn_core::internal::storage::migrated_test_db("run-queue-unblock-held.db").await,
    );
    orch.update_settings(cairn_core::models::UpdateSettings {
        max_concurrent_executions: Some(1),
        ..Default::default()
    })
    .unwrap();
    let db = orch.db.local.clone();
    seed_project(&db).await;
    // `parent` holds the one seat by its place; `due` wants one below it.
    for (n, id, job_status, turn_state) in [
        (1, "parent", "running", "yielded"),
        (2, "due", "pending", "complete"),
    ] {
        db.execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i-{id}','p',{n},'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('{id}','recipe-default','i-{id}','p','running',{n},1);
             INSERT INTO jobs(id,execution_id,project_id,status,created_at,updated_at)
               VALUES('j-{id}','{id}','p','{job_status}',1,1);
             INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t-{id}','s-{id}','j-{id}',1,'{turn_state}','initial',1,1);
             UPDATE jobs SET current_turn_id='t-{id}' WHERE id='j-{id}';"
        ))
        .await
        .unwrap();
    }
    db.execute_script(
        "INSERT INTO turns(id,session_id,run_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at)
           VALUES('marker','s-parent',NULL,'j-parent',2,'t-parent','complete','dependency_unblock',2,2);
         UPDATE jobs SET current_turn_id='marker' WHERE id='j-parent';
         INSERT INTO provider_limit_holds(id,job_id,turn_id,backend,boundary_source,kind,created_at,updated_at)
           VALUES('h-due','j-due','t-due','claude','queue','launch',1,1),
                 ('h-parent','j-parent','marker','claude','queue','resume',2,2);",
    )
    .await
    .unwrap();
    seed_stored_status(&db).await;

    let state = settle(&orch).await.unwrap();
    let parent = state.item("parent").unwrap();
    assert_eq!(parent.activity, Activity::Active);
    assert!(parent.runs, "the owed resume holds its seat");
    assert_eq!(recorded_state(parent), None, "never reads as queued");
    assert!(!state.runs("due"), "nothing else takes the full cap");
    assert_eq!(
        db.query_opt_text("SELECT queue_state FROM executions WHERE id = 'parent'", ())
            .await
            .unwrap(),
        None
    );
}

/// The launch seam every wake goes through: with the one seat taken by running
/// work, a dormant execution's launch is held as queued, unless it carries the
/// operator's own message, which runs the addressed agent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_launch_with_no_seat_is_held_unless_it_carries_the_operators_message() {
    let orch = cairn_resources::testing::test_orchestrator(
        cairn_core::internal::storage::migrated_test_db("run-queue-launch.db").await,
    );
    orch.update_settings(cairn_core::models::UpdateSettings {
        max_concurrent_executions: Some(1),
        ..Default::default()
    })
    .unwrap();
    let db = orch.db.local.clone();
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('p','w','P','p','/tmp/p',1,1);",
    )
    .await
    .unwrap();
    for (n, id, turn_state) in [(1, "busy", "running"), (2, "idle", "complete")] {
        db.execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i-{id}','p',{n},'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('{id}','recipe-default','i-{id}','p','running',{n},1);
             INSERT INTO jobs(id,execution_id,project_id,status,created_at,updated_at)
               VALUES('j-{id}','{id}','p','running',1,1);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('s-{id}','j-{id}','claude','native-{id}','open',1,1,1);
             INSERT INTO runs(id,job_id,session_id,status,created_at,updated_at)
               VALUES('r-{id}','j-{id}','s-{id}','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t-{id}','s-{id}','r-{id}','j-{id}',1,'{turn_state}','initial',1,1);
             UPDATE jobs SET current_turn_id='t-{id}' WHERE id='j-{id}';"
        ))
        .await
        .unwrap();
    }
    // Raw inserts are not writers: give the seeded rows their stored facts.
    seed_stored_status(&db).await;
    let refusal =
        cairn_core::internal::orchestrator::wakes::queue_job_refusal(&orch, &db, "j-idle")
            .await
            .unwrap();
    assert_eq!(refusal.as_deref(), Some("Queued 1"));
    assert_eq!(
        cairn_core::internal::orchestrator::wakes::queue_job_refusal(&orch, &db, "j-busy")
            .await
            .unwrap(),
        None,
        "the first entry holds the seat"
    );
    db.execute_script(
        "INSERT INTO queued_messages(id,job_id,content,delivery,created_at,kind)
           VALUES('m','j-idle','?','queue',2,'operator');",
    )
    .await
    .unwrap();
    assert_eq!(
        cairn_core::internal::orchestrator::wakes::queue_job_refusal(&orch, &db, "j-idle")
            .await
            .unwrap(),
        None,
        "the operator's own message runs the addressed agent"
    );
}

/// The executions' jobs that hold the queue's displacement intent (an active
/// queue yield), sorted.
async fn displaced_jobs(db: &LocalDb) -> Vec<String> {
    let mut jobs = db
        .query_all(
            "SELECT job_id FROM provider_limit_holds
              WHERE state='active' AND kind='yield' AND boundary_source='queue'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    jobs.sort();
    jobs
}

/// A lowered cap displaces from the bottom: every running job of each
/// execution pushed below the line (a sub-agent task, which shares its
/// parent's execution, included) gets its boundary displacement intent, while
/// a turn serving the operator's own message, delivered before it started, is
/// spared even below the line. A settle repeated after that arms nothing new.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lowered_cap_displaces_from_the_bottom_and_spares_the_operators_turn() {
    let orch = cairn_resources::testing::test_orchestrator(
        cairn_core::internal::storage::migrated_test_db("run-queue-lowered-cap.db").await,
    );
    orch.update_settings(cairn_core::models::UpdateSettings {
        max_concurrent_executions: Some(3),
        ..Default::default()
    })
    .unwrap();
    let db = orch.db.local.clone();
    seed_project(&db).await;
    for (n, id) in [(1, "top"), (2, "addressed"), (3, "bottom")] {
        db.execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i-{id}','p',{n},'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('{id}','recipe-default','i-{id}','p','running',{n},1);
             INSERT INTO jobs(id,execution_id,project_id,status,created_at,updated_at)
               VALUES('j-{id}','{id}','p','running',1,1);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('s-{id}','j-{id}','claude','native-{id}','open',1,1,1);
             INSERT INTO runs(id,job_id,session_id,status,created_at,updated_at)
               VALUES('r-{id}','j-{id}','s-{id}','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at)
               VALUES('t0-{id}','s-{id}','r-{id}','j-{id}',1,'complete','initial',1,5,5);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at)
               VALUES('t-{id}','s-{id}','r-{id}','j-{id}',2,'t0-{id}','running','follow_up',7,7);
             UPDATE jobs SET current_turn_id='t-{id}' WHERE id='j-{id}';"
        ))
        .await
        .unwrap();
    }
    // `bottom` has a sub-agent task running under the same execution.
    db.execute_script(
        "INSERT INTO jobs(id,execution_id,parent_job_id,project_id,status,created_at,updated_at)
           VALUES('j-task','bottom','j-bottom','p','running',1,1);
         INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
           VALUES('s-task','j-task','claude','native-task','open',1,1,1);
         INSERT INTO runs(id,job_id,session_id,status,created_at,updated_at)
           VALUES('r-task','j-task','s-task','live',1,1);
         INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
           VALUES('t-task','s-task','r-task','j-task',1,'running','initial',7,7);
         UPDATE jobs SET current_turn_id='t-task' WHERE id='j-task';
         INSERT INTO queued_messages(id,job_id,content,delivery,created_at,delivered_at,kind)
           VALUES('m','j-addressed','?','queue',6,6,'operator');",
    )
    .await
    .unwrap();
    seed_stored_status(&db).await;

    let wide = settle(&orch).await.unwrap();
    assert!(["top", "addressed", "bottom"]
        .iter()
        .all(|id| wide.runs(id)));
    assert!(displaced_jobs(&db).await.is_empty());

    orch.update_settings(cairn_core::models::UpdateSettings {
        max_concurrent_executions: Some(1),
        ..Default::default()
    })
    .unwrap();
    let narrow = settle(&orch).await.unwrap();
    assert!(narrow.runs("top"));
    assert!(!narrow.runs("addressed") && !narrow.runs("bottom"));
    assert_eq!(
        displaced_jobs(&db).await,
        ["j-bottom", "j-task"],
        "the bottom execution and its task stop; the operator's turn runs on"
    );
    settle(&orch).await.unwrap();
    assert_eq!(displaced_jobs(&db).await, ["j-bottom", "j-task"]);
}

/// The facts read as it stood before cairn/7718: every live execution on the
/// runner, unbounded by the list or by status. The oracle for the bounded read.
const UNBOUNDED_LIVE_EXECUTIONS_SQL: &str = concat!(
    "SELECT e.id, e.issue_id, i.parent_thread_id,
            CASE WHEN e.status IN ('running', 'paused') AND NOT (",
    cairn_db::gated_unreleased_sql!(),
    ") THEN 1 ELSE 0 END,
            COALESCE(e.released_at, e.started_at), e.queue_state, i.project_id
       FROM executions e JOIN issues i ON i.id = e.issue_id
      WHERE e.lifecycle IN ('canonical', 'pending')
        AND COALESCE(e.runner_device_id, ?1) = ?1 AND ",
    cairn_db::live_execution_sql!()
);

/// What the unbounded read gave: facts, the known ids, and each live
/// execution's recorded queue state.
async fn unbounded_facts(
    db: &LocalDb,
    device: &str,
    stored: &[StoredRow],
) -> (
    HashMap<String, ExecutionFact>,
    HashSet<String>,
    HashMap<String, Option<String>>,
) {
    let rows = db
        .query_all(
            UNBOUNDED_LIVE_EXECUTIONS_SQL,
            (device.to_string(),),
            |row| {
                Ok((
                    row.text(0)?,
                    ExecutionFact {
                        issue_id: row.text(1)?,
                        project_id: row.text(6)?,
                        thread_id: row.opt_text(2)?,
                        joinable: row.i64(3)? != 0,
                        since: row.opt_i64(4)?.unwrap_or(0),
                        activity: Activity::Dormant,
                        external_wait: None,
                    },
                    row.opt_text(5)?,
                ))
            },
        )
        .await
        .unwrap();
    let doing = db
        .read(|conn| {
            Box::pin(
                async move { cairn_db::stored_status::jobs::non_dormant_executions(conn).await },
            )
        })
        .await
        .unwrap();
    let mut facts = HashMap::new();
    let mut states = HashMap::new();
    let mut known: HashSet<String> = HashSet::new();
    for (id, mut fact, state) in rows {
        if let Some(activity) = doing.get(&id) {
            fact.activity = *activity;
        }
        known.insert(id.clone());
        states.insert(id.clone(), state);
        facts.insert(id, fact);
    }
    for row in stored {
        let present = db
            .query_opt_text(
                "SELECT id FROM executions WHERE id = ?1",
                (row.execution_id.clone(),),
            )
            .await
            .unwrap();
        known.extend(present);
    }
    (facts, known, states)
}

/// Execution `id` on its own issue number `n`, in `status` and `lifecycle`,
/// started at `n`; its issue merged when `resolved`.
async fn seed_shaped(
    db: &LocalDb,
    n: usize,
    id: &str,
    status: &str,
    lifecycle: &str,
    resolved: bool,
) {
    let merged = if resolved { "5" } else { "NULL" };
    db.execute_script(format!(
        "INSERT INTO issues(id,project_id,number,title,status,merged_at,created_at,updated_at)
           VALUES('i-{id}','p',{n},'I','active',{merged},1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,lifecycle,started_at,seq)
           VALUES('{id}','recipe-default','i-{id}','p','{status}','{lifecycle}',{n},1);"
    ))
    .await
    .unwrap();
}

/// cairn/7718: the facts read takes only the list's own rows and the
/// executions that can join it, never history, and the queue it decides is the
/// one the unbounded read decided. History here is every finished shape, on
/// resolved and unresolved issues; beside it are runnable, held, listed and
/// foreign executions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_facts_read_skips_history_and_decides_what_the_unbounded_read_did() {
    use cairn_core::internal::execution::approvals::testing::{
        assert_index_only, query_plan, steps_reaching,
    };
    use cairn_db::turso::Value;

    let orch = cairn_resources::testing::test_orchestrator(
        cairn_core::internal::storage::migrated_test_db("run-queue-history.db").await,
    );
    let db = orch.db.local.clone();
    let device = orch.anon_device_manager.device_id();
    seed_project(&db).await;

    let mut n = 100;
    for status in ["complete", "failed", "cancelled"] {
        for lifecycle in ["canonical", "superseded", "withdrawn"] {
            for resolved in [true, false] {
                for copy in 0..4 {
                    n += 1;
                    let id = format!("history-{status}-{lifecycle}-{resolved}-{copy}");
                    seed_shaped(&db, n, &id, status, lifecycle, resolved).await;
                }
            }
        }
    }
    for (n, id, status, lifecycle, resolved) in [
        (3, "run-b", "paused", "canonical", false),
        (5, "run-a", "running", "canonical", false),
        (6, "run-pending", "running", "pending", false),
        (1, "run-released", "running", "canonical", false),
        (7, "run-merged", "running", "canonical", true),
        (8, "run-superseded", "running", "superseded", false),
        (9, "run-foreign", "running", "canonical", false),
        (10, "held", "held", "canonical", false),
        (11, "member-complete", "complete", "canonical", false),
        (12, "member-failed", "failed", "canonical", false),
        (13, "member-merged", "complete", "canonical", true),
        (14, "member-cancelled", "cancelled", "canonical", false),
    ] {
        seed_shaped(&db, n, id, status, lifecycle, resolved).await;
    }
    db.execute_script(
        "UPDATE issues SET parent_thread_id = NULL WHERE id = 'i-run-a';
         UPDATE executions SET released_at = 7, queue_state = 'queued' WHERE id = 'run-released';
         INSERT INTO execution_gates(id, execution_id, seq, predicate_json, created_at)
           VALUES('g-released', 'run-released', 0, '{\"fact\":\"clock\"}', 1),
                 ('g-held', 'held', 0, '{\"fact\":\"clock\"}', 1);
         UPDATE executions SET runner_device_id = 'elsewhere' WHERE id = 'run-foreign';
         UPDATE executions SET queue_state = 'parked' WHERE id = 'member-failed';
         INSERT INTO run_queue(execution_id, issue_id, rank, parked_at, added_at)
           VALUES('member-complete', 'i-member-complete', 1, NULL, 1),
                 ('ghost', 'i-ghost', 2, NULL, 1),
                 ('member-merged', 'i-member-merged', 3, NULL, 1),
                 ('member-cancelled', 'i-member-cancelled', 4, NULL, 1),
                 ('member-failed', 'i-member-failed', 5, 1, 1);",
    )
    .await
    .unwrap();
    seed_job(&db, "run-a", "j-run-a", "running").await;
    seed_job(&db, "member-complete", "j-member-complete", "complete").await;
    seed_stored_status(&db).await;

    let stored = stored_rows(&db).await.unwrap();
    let (facts, known, located) = execution_facts(&orch, &stored).await.unwrap();
    let (old_facts, old_known, old_states) = unbounded_facts(&db, &device, &stored).await;

    // Not one history row is read, live or not.
    assert!(
        facts.keys().all(|id| !id.starts_with("history-")),
        "{facts:?}"
    );
    let ours = plan_membership(stored.clone(), &facts, &known);
    let theirs = plan_membership(stored.clone(), &old_facts, &old_known);
    assert_eq!(ours, theirs);
    assert_eq!(ours.dropped, ["member-merged"]);
    assert_eq!(
        order(&ours.rows),
        [
            "member-complete",
            "ghost",
            "member-cancelled",
            "run-b",
            "run-a",
            "run-pending",
            "run-released"
        ]
    );
    let state = decide(&ours.rows, &facts, CAP);
    assert_eq!(state, decide(&theirs.rows, &old_facts, CAP));
    for item in &state.items {
        assert_eq!(
            located
                .get(&item.execution_id)
                .map(|(_, recorded)| recorded.clone()),
            old_states.get(&item.execution_id).cloned(),
            "{}",
            item.execution_id
        );
    }

    // The plans: the runnable half scans only the partial live index, and the
    // listed half and the presence probe seek each listed id, so both cost the
    // list's length. Turso takes the primary key for that seek.
    let runnable = query_plan(
        &db,
        RUNNABLE_EXECUTIONS_SQL.to_string(),
        vec![Value::Text(device.clone())],
    )
    .await;
    assert_index_only(&runnable, &["e"]);
    assert!(
        steps_reaching(&runnable, "e")
            .iter()
            .all(|step| step.contains("USING COVERING INDEX idx_executions_live")),
        "{runnable}"
    );
    let values = vec![
        Value::Text(device.clone()),
        Value::Text("member-complete".into()),
        Value::Text("ghost".into()),
    ];
    for sql in [LISTED_EXECUTIONS_SQL, PRESENT_EXECUTIONS_SQL] {
        let sql = format!("{sql}{}", listed_ids(2));
        let plan = query_plan(&db, sql.clone(), values.clone()).await;
        let steps = steps_reaching(&plan, "e");
        assert!(!steps.is_empty(), "{sql}:\n{plan}");
        assert!(
            steps
                .iter()
                .all(|step| step.starts_with("SEARCH ") && step.contains("(id=?)")),
            "{sql}:\n{plan}"
        );
    }
}

/// Every placement evidence table reads through the real `cairn://db` route,
/// each query answering from its own table. (The core inverted-scorer test
/// proves the worker writes evidence to each of these tables.)
#[tokio::test]
async fn placement_evidence_tables_read_through_the_db_resource() {
    use cairn_core::internal::mcp::types::McpCallbackRequest;
    use cairn_resources::testing::produce_cairn_resource;

    let orch = cairn_resources::testing::test_orchestrator(
        cairn_core::internal::storage::migrated_test_db("placement-evidence-db-route.db").await,
    );
    let tables = [
        ("queue_placements", "(id) VALUES('row-{k}')"),
        ("queue_comparisons", "(id) VALUES('row-{k}')"),
        (
            "queue_overrides",
            "(id,execution_id,membership_id,actor_json,operation,created_at)
               VALUES('row-{k}','e','m','{{}}','move',1)",
        ),
        ("queue_placement_jobs", "(id) VALUES('row-{k}')"),
        (
            "queue_position_locks",
            "(execution_id,membership_id,actor_json,created_at) VALUES('row-{k}','m','{{}}',1)",
        ),
    ];
    // A distinct count per table: a query answered by any other table fails.
    for (index, (table, values)) in tables.iter().enumerate() {
        for k in 0..=index {
            let values = values.replace("{k}", &k.to_string()).replace("{{}}", "{}");
            orch.db
                .local
                .execute(format!("INSERT INTO {table}{values}"), ())
                .await
                .unwrap();
        }
    }
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: None,
        tool: "read".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    for (index, (table, _)) in tables.iter().enumerate() {
        let uri = format!("cairn://db?sql=SELECT '{table}:' || COUNT(*) AS evidence FROM {table}");
        let read = produce_cairn_resource(&orch, &request, &uri).await;
        let expected = format!("{table}:{}", index + 1);
        assert!(
            read.content.contains(&expected),
            "{uri} reads {expected}: {}",
            read.content
        );
    }
}
