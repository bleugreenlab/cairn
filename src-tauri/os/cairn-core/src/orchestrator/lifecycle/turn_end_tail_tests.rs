//! The turn-end tail runs off the provider reader, one tail at a time per job,
//! owed durably until it ends, and fenced against a newer turn on its job.

use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::finalize::run_turn_end_tail;
use super::turn_end_tail::{replay_owed_turn_end_tails, OwedReplay, TailOrder};
use super::warm_completion_tests::{
    register_warm_process, seed_top_level_run, test_db, test_orchestrator, turn_state,
};
use super::watchdog_recovery::test_hooks::{self, Seam};
use crate::fleet::runner_events::RunnerEventKind;
use crate::orchestrator::lifecycle::transition_to_warm_state;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{run_db_blocking, RowExt};

const HOLD: Duration = Duration::from_secs(10);

fn exec(orch: &Orchestrator, sql: &'static str) {
    let db = orch.db.local.clone();
    run_db_blocking(move || async move {
        db.execute_script(sql)
            .await
            .map_err(|error| error.to_string())
    })
    .unwrap();
}

fn owed_markers(orch: &Orchestrator) -> Vec<String> {
    let db = orch.db.local.clone();
    run_db_blocking(move || async move {
        db.query_all(
            "SELECT turn_id FROM turn_end_tails_owed ORDER BY turn_id",
            (),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())
    })
    .unwrap()
}

/// The `turn_end_tail_slow` facts recorded so far, as `(occurred_at_ms,
/// detail)`: from the runner-event sink's buffer while it has no journal, else
/// from the journal's rows once flushed.
fn slow_rows(orch: &Orchestrator) -> Vec<(u64, serde_json::Value)> {
    let events = orch.fleet.runner_events();
    if !events.journal_state().attached {
        return events
            .recent()
            .into_iter()
            .filter(|event| event.kind == RunnerEventKind::TurnEndTailSlow)
            .map(|event| (event.occurred_at_ms, event.detail))
            .collect();
    }
    assert!(events.flush(Duration::from_secs(10)));
    let db = orch.db.local.clone();
    run_db_blocking(move || async move {
        db.query_all(
            "SELECT occurred_at_ms, detail_json FROM runner_events
              WHERE kind = 'turn_end_tail_slow'",
            (),
            |row| {
                Ok((
                    row.i64(0)? as u64,
                    serde_json::from_str(&row.text(1)?).unwrap(),
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())
    })
    .unwrap()
}

async fn wait_idle(orch: &Orchestrator) {
    let tails = orch.turn_end_tails.clone();
    tokio::task::spawn_blocking(move || tails.wait_idle())
        .await
        .unwrap();
}

/// A hook that reports each arrival and holds the first one until released.
fn hold_first(arrived: mpsc::Sender<()>, release: mpsc::Receiver<()>) -> test_hooks::Hook {
    let release = Mutex::new(Some(release));
    let arrived = Mutex::new(arrived);
    Arc::new(move || {
        let _ = arrived.lock().unwrap().send(());
        if let Some(release) = release.lock().unwrap().take() {
            let _ = release.recv_timeout(HOLD);
        }
    })
}

#[tokio::test]
async fn the_reader_returns_while_its_tail_is_held_and_the_tail_runs_once() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-lane", "job-lane", "turn-lane", "none").await;
    let orch = test_orchestrator(db);
    orch.turn_end_tails.run_on_lanes();
    register_warm_process(&orch, "run-lane", Some("job-lane"));
    orch.process_state
        .set_current_turn_id("run-lane", Some("turn-lane"));
    let (arrived_tx, arrived) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let _hook = test_hooks::set(
        &orch.db.local,
        Seam::TurnEndTailStep("recompute"),
        hold_first(arrived_tx, release_rx),
    );
    let mut completions = orch.run_completions.subscribe();

    assert!(transition_to_warm_state(&orch, "run-lane", None));
    arrived
        .recv_timeout(HOLD)
        .expect("the lane reaches the recompute");

    // The reader is back while its tail is held at the recompute: the turn is
    // settled and owed, and nothing after the recompute has run.
    assert_eq!(turn_state(&orch, "turn-lane").await, "complete");
    assert_eq!(owed_markers(&orch), vec!["turn-lane".to_string()]);
    assert!(
        completions.try_recv().is_err(),
        "the completion broadcast follows the held recompute"
    );

    release.send(()).unwrap();
    wait_idle(&orch).await;
    assert_eq!(completions.try_recv().ok().as_deref(), Some("run-lane"));
    assert!(completions.try_recv().is_err(), "the tail ran once");
    assert!(owed_markers(&orch).is_empty(), "the lane clears the marker");
}

/// A callback repeated with the owner it captured before the first one released
/// the turn is refused, and leaves the first callback's owed marker standing
/// while its tail runs.
#[tokio::test]
async fn a_refused_repeat_callback_keeps_the_owed_marker_of_the_first() {
    use crate::models::TurnState;
    use crate::orchestrator::lifecycle::transition_owned_completion_to_warm;
    let db = test_db().await;
    seed_top_level_run(&db, "run-twice", "job-twice", "turn-twice", "none").await;
    let orch = test_orchestrator(db);
    orch.turn_end_tails.run_on_lanes();
    register_warm_process(&orch, "run-twice", Some("job-twice"));
    orch.process_state
        .set_current_turn_id("run-twice", Some("turn-twice"));
    let identity = orch
        .process_state
        .capture_process_identity("run-twice")
        .unwrap();
    let owner = orch
        .process_state
        .capture_turn_owner_for_identity(&identity)
        .unwrap();
    let (arrived_tx, arrived) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let _hook = test_hooks::set(
        &orch.db.local,
        Seam::TurnEndTailStep("recompute"),
        hold_first(arrived_tx, release_rx),
    );
    let complete = || Some((TurnState::Complete, None));

    assert!(transition_owned_completion_to_warm(
        &orch,
        &identity,
        Some(&owner),
        complete()
    ));
    arrived.recv_timeout(HOLD).expect("the first tail is held");
    assert!(!transition_owned_completion_to_warm(
        &orch,
        &identity,
        Some(&owner),
        complete()
    ));
    assert_eq!(
        owed_markers(&orch),
        vec!["turn-twice".to_string()],
        "the refused callback leaves the first one's obligation owed"
    );

    release.send(()).unwrap();
    wait_idle(&orch).await;
    assert!(owed_markers(&orch).is_empty());
}

/// A turn end's launch is fenced where it happens: once another turn heads
/// the job, the launch is refused under the job's launch lock.
#[tokio::test]
async fn a_launch_for_a_turn_that_no_longer_heads_its_job_is_refused() {
    use crate::execution::jobs::{continue_job_impl, ResumeContext, WakeCause};
    let db = test_db().await;
    seed_top_level_run(&db, "run-head", "job-head", "turn-head", "none").await;
    let orch = test_orchestrator(db);
    exec(
        &orch,
        "UPDATE turns SET state = 'complete' WHERE id = 'turn-head';
         INSERT INTO turns (id, session_id, job_id, run_id, sequence, state, start_reason, created_at, updated_at)
           VALUES ('turn-before','sess-attn','job-head','run-head',0,'complete','initial',0,0);",
    );
    let launched = {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            continue_job_impl(
                WakeCause::System,
                &orch,
                "job-head",
                None,
                None,
                Some(ResumeContext {
                    expected_head_turn_id: Some("turn-before".into()),
                    ..Default::default()
                }),
            )
        })
        .await
        .unwrap()
    };
    assert_eq!(
        launched.err().as_deref(),
        Some(crate::execution::jobs::lifecycle::HEAD_MOVED_REFUSAL)
    );
    let turns = {
        let db = orch.db.local.clone();
        run_db_blocking(move || async move {
            db.query_opt_i64("SELECT COUNT(*) FROM turns WHERE job_id = 'job-head'", ())
                .await
                .map_err(|error| error.to_string())
        })
        .unwrap()
    };
    assert_eq!(turns, Some(2), "the refused launch mints no turn");
}

/// Record each arrival at the given steps, in order.
fn record_steps(
    orch: &Orchestrator,
    steps: &[&'static str],
) -> (Arc<Mutex<Vec<&'static str>>>, Vec<test_hooks::HookGuard>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let guards = steps
        .iter()
        .map(|step| {
            let (seen, step) = (seen.clone(), *step);
            test_hooks::set(
                &orch.db.local,
                Seam::TurnEndTailStep(step),
                Arc::new(move || seen.lock().unwrap().push(step)),
            )
        })
        .collect();
    (seen, guards)
}

/// A tail stops at its first failed step: nothing after it runs, so the
/// inline waiters never hear of a child whose status was not recomputed. The
/// retry resumes there, runs each remaining step once, and clears the marker.
#[tokio::test]
async fn a_failed_step_stops_the_tail_and_its_retry_resumes_there() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-retry", "job-retry", "turn-retry", "none").await;
    let orch = test_orchestrator(db);
    exec(
        &orch,
        "UPDATE turns SET state = 'complete' WHERE id = 'turn-retry';
         INSERT INTO turn_end_tails_owed (turn_id, job_id, run_id, owed_at_ms)
           VALUES ('turn-retry','job-retry','run-retry',1);",
    );
    let (seen, _hooks) = record_steps(
        &orch,
        &["turn_end_checks", "recompute", "completion_broadcast"],
    );
    orch.turn_end_tails.inject_failure("recompute", 1);
    let mut completions = orch.run_completions.subscribe();

    let order = TailOrder::settled_now("run-retry", Some("job-retry".into()), Some("turn-retry"));
    orch.turn_end_tails.submit(&orch, order);

    assert_eq!(
        *seen.lock().unwrap(),
        vec![
            "turn_end_checks",
            "recompute",
            "recompute",
            "completion_broadcast"
        ],
        "the first attempt stops at the failed recompute; the retry resumes there"
    );
    assert_eq!(completions.try_recv().ok().as_deref(), Some("run-retry"));
    assert!(completions.try_recv().is_err(), "the broadcast runs once");
    assert!(owed_markers(&orch).is_empty());
}

/// A recompute that fails on every attempt never lets the tail announce the
/// job: running out of retries proves nothing about its status. The marker
/// waits for boot.
#[tokio::test]
async fn a_recompute_that_keeps_failing_never_announces_a_stale_status() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-stuck", "job-stuck", "turn-stuck", "none").await;
    let orch = test_orchestrator(db);
    exec(
        &orch,
        "UPDATE turns SET state = 'complete' WHERE id = 'turn-stuck';
         INSERT INTO turn_end_tails_owed (turn_id, job_id, run_id, owed_at_ms)
           VALUES ('turn-stuck','job-stuck','run-stuck',1);",
    );
    let (seen, _hooks) = record_steps(&orch, &["recompute", "completion_broadcast"]);
    orch.turn_end_tails.inject_failure("recompute", usize::MAX);
    let mut completions = orch.run_completions.subscribe();

    let order = TailOrder::settled_now("run-stuck", Some("job-stuck".into()), Some("turn-stuck"));
    orch.turn_end_tails.submit(&orch, order);

    assert_eq!(
        *seen.lock().unwrap(),
        vec!["recompute", "recompute", "recompute", "recompute"],
        "the first attempt and three retries, each stopping at the recompute"
    );
    assert!(completions.try_recv().is_err(), "nothing announced the job");
    assert_eq!(owed_markers(&orch), vec!["turn-stuck".to_string()]);
}

/// The tail's one slow fact accounts for every attempt: a step that was slow
/// and failed is in it, beside the retry that then succeeded.
#[tokio::test]
async fn a_retried_tails_slow_fact_keeps_every_attempts_steps() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-sum", "job-sum", "turn-sum", "none").await;
    let orch = test_orchestrator(db);
    orch.turn_end_tails.set_slow_threshold_ms(0);
    orch.turn_end_tails.inject_failure("recompute", 1);

    orch.turn_end_tails.submit(
        &orch,
        TailOrder::settled_now("run-sum", Some("job-sum".into()), None),
    );
    let rows = slow_rows(&orch);
    assert_eq!(rows.len(), 1, "one fact for the tail, not one per attempt");
    let (_, detail) = &rows[0];
    assert_eq!(detail["retries"], 1);
    let recomputes: Vec<u64> = detail["steps"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|step| step["step"] == "recompute")
        .map(|step| step["attempt"].as_u64().unwrap())
        .collect();
    assert_eq!(recomputes, vec![1], "the retry's recompute is timed");
}

/// A tail that fails keeps its place: it is retried at the head of its job's
/// lane, so a later tail of the same job, submitted while it backs off, runs
/// only after it.
#[tokio::test]
async fn a_retried_tail_keeps_its_place_ahead_of_the_jobs_next_tail() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-a", "job-fifo", "turn-a", "none").await;
    let orch = test_orchestrator(db);
    orch.turn_end_tails.run_on_lanes();
    orch.turn_end_tails.inject_failure("recompute", 1);
    let (arrived_tx, arrived) = mpsc::channel();
    let arrived_tx = Mutex::new(arrived_tx);
    let _hook = test_hooks::set(
        &orch.db.local,
        Seam::TurnEndTailStep("recompute"),
        Arc::new(move || {
            let _ = arrived_tx.lock().unwrap().send(());
        }),
    );
    let mut completions = orch.run_completions.subscribe();

    orch.turn_end_tails.submit(
        &orch,
        TailOrder::settled_now("run-a", Some("job-fifo".into()), None),
    );
    arrived
        .recv_timeout(HOLD)
        .expect("the first tail reaches the recompute it fails");
    assert!(orch.turn_end_tails.live_jobs().contains("job-fifo"));
    orch.turn_end_tails.submit(
        &orch,
        TailOrder::settled_now("run-b", Some("job-fifo".into()), None),
    );
    wait_idle(&orch).await;

    let order: Vec<String> = std::iter::from_fn(|| completions.try_recv().ok()).collect();
    assert_eq!(order, vec!["run-a".to_string(), "run-b".to_string()]);
}

/// The sweeps leave a job to its tail exactly while the tail is live, however
/// old its marker. A tail out of retries has no lane: its job is the sweeps'
/// again, and its marker waits for boot.
#[tokio::test]
async fn the_sweeps_defer_to_a_live_tail_not_to_its_markers_age() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-live", "job-live", "turn-live", "none").await;
    let orch = test_orchestrator(db);
    orch.turn_end_tails.run_on_lanes();
    let old_marker = "INSERT INTO turn_end_tails_owed (turn_id, job_id, run_id, owed_at_ms)
                        VALUES ('turn-live','job-live','run-live',1)";
    exec(&orch, old_marker);
    let (arrived_tx, arrived) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let _hold = test_hooks::set(
        &orch.db.local,
        Seam::TurnEndTailStep("recompute"),
        hold_first(arrived_tx, release_rx),
    );
    let order = || TailOrder::settled_now("run-live", Some("job-live".into()), Some("turn-live"));

    orch.turn_end_tails.submit(&orch, order());
    arrived.recv_timeout(HOLD).expect("the tail is held");
    assert!(
        orch.turn_end_tails.live_jobs().contains("job-live"),
        "a live tail holds its job, whatever its marker's age"
    );
    release.send(()).unwrap();
    wait_idle(&orch).await;
    assert!(owed_markers(&orch).is_empty());

    exec(&orch, old_marker);
    orch.turn_end_tails.inject_failure("recompute", usize::MAX);
    orch.turn_end_tails.submit(&orch, order());
    wait_idle(&orch).await;
    assert!(
        orch.turn_end_tails.live_jobs().is_empty(),
        "a tail out of retries no longer holds its job"
    );
    assert_eq!(owed_markers(&orch), vec!["turn-live".to_string()]);
}

/// A goal admission waiting on a lane is released when its tail stops short,
/// whether at a failed step or by panicking, and is told the status may be
/// stale.
#[tokio::test]
async fn a_waiter_is_released_unsettled_by_a_failed_or_panicked_tail() {
    for case in ["failed", "panicked"] {
        let db = test_db().await;
        seed_top_level_run(&db, "run-wait", "job-wait", "turn-wait", "none").await;
        let orch = test_orchestrator(db);
        orch.turn_end_tails.run_on_lanes();
        let (arrived_tx, arrived) = mpsc::channel();
        let (release, release_rx) = mpsc::channel();
        let _hold = test_hooks::set(
            &orch.db.local,
            Seam::TurnEndTailStep("turn_end_checks"),
            hold_first(arrived_tx, release_rx),
        );
        let _panic = (case == "panicked").then(|| {
            test_hooks::set(
                &orch.db.local,
                Seam::TurnEndTailStep("recompute"),
                Arc::new(|| panic!("a tail that panics at its recompute")),
            )
        });
        if case == "failed" {
            // Out of retries: the wait lasts through every backoff.
            orch.turn_end_tails.inject_failure("recompute", usize::MAX);
        }

        orch.turn_end_tails.submit(
            &orch,
            TailOrder::settled_now("run-wait", Some("job-wait".into()), None),
        );
        arrived.recv_timeout(HOLD).expect("the tail is held");
        let waiter = {
            let tails = orch.turn_end_tails.clone();
            std::thread::spawn(move || tails.wait_for_job("job-wait"))
        };
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            !waiter.is_finished(),
            "{case}: the waiter waits for the lane"
        );
        release.send(()).unwrap();
        let wait = waiter
            .join()
            .unwrap()
            .expect("there was a lane to wait for");
        assert!(
            !wait.settled,
            "{case}: a drained lane is not a written status"
        );
    }
}

#[tokio::test]
async fn one_job_runs_its_tails_in_order_and_never_holds_another_job() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-a1", "job-a", "turn-a1", "none").await;
    let orch = test_orchestrator(db);
    exec(
        &orch,
        "INSERT INTO jobs (id, issue_id, project_id, status, node_name, uri_segment, created_at, updated_at)
           VALUES ('job-b','i-attn','p-attn','running','other','other',1,1);
         INSERT INTO runs (id, job_id, status, created_at, updated_at) VALUES
           ('run-a2','job-a','live',1,1), ('run-b','job-b','live',1,1);",
    );
    orch.turn_end_tails.run_on_lanes();
    let (arrived_tx, arrived) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let _hook = test_hooks::set(
        &orch.db.local,
        Seam::TurnEndTailStep("recompute"),
        hold_first(arrived_tx, release_rx),
    );
    let order = |run: &str, job: &str| TailOrder::settled_now(run, Some(job.to_string()), None);

    orch.turn_end_tails.submit(&orch, order("run-a1", "job-a"));
    arrived
        .recv_timeout(HOLD)
        .expect("job a's first tail starts");
    orch.turn_end_tails.submit(&orch, order("run-a2", "job-a"));
    orch.turn_end_tails.submit(&orch, order("run-b", "job-b"));
    arrived
        .recv_timeout(HOLD)
        .expect("job b's tail runs while job a's is held");
    assert!(
        arrived.recv_timeout(Duration::from_millis(200)).is_err(),
        "job a's second tail waits for its first"
    );

    let waiter = {
        let tails = orch.turn_end_tails.clone();
        std::thread::spawn(move || tails.wait_for_job("job-a"))
    };
    std::thread::sleep(Duration::from_millis(100));
    assert!(
        !waiter.is_finished(),
        "a wait on job a lasts while its lane does"
    );

    release.send(()).unwrap();
    arrived
        .recv_timeout(HOLD)
        .expect("job a's second tail runs after its first");
    assert!(waiter.join().unwrap().is_some());
    wait_idle(&orch).await;
    assert_eq!(orch.turn_end_tails.wait_for_job("job-a"), None);
}

#[tokio::test]
async fn a_newer_head_turn_skips_the_run_facing_steps_but_not_the_recompute() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-fence", "job-fence", "turn-fence", "none").await;
    let orch = test_orchestrator(db);
    exec(
        &orch,
        "UPDATE turns SET state = 'complete' WHERE id = 'turn-fence';
         INSERT INTO turns (id, session_id, job_id, run_id, sequence, state, start_reason, created_at, updated_at)
           VALUES ('turn-next','sess-attn','job-fence','run-fence',2,'running','user_message',2,2);",
    );
    let admitted = orch.clone();
    let _hook = test_hooks::set(
        &orch.db.local,
        Seam::TurnEndTailStep("recompute"),
        Arc::new(move || {
            exec(
                &admitted,
                "UPDATE jobs SET current_turn_id = 'turn-next' WHERE id = 'job-fence'",
            )
        }),
    );

    let order = TailOrder::settled_now("run-fence", Some("job-fence".into()), Some("turn-fence"));
    let report = run_turn_end_tail(&orch, &order);

    assert_eq!(report.outcome, "superseded:missing_return");
    let ran: Vec<_> = report.steps.iter().map(|(name, _, _)| *name).collect();
    assert_eq!(
        ran,
        vec![
            "turn_end_checks",
            "recompute",
            "reduce_nodeless_child",
            "turn_end_emit",
            "parent_resume",
            "completion_broadcast",
        ],
        "the successor owns the follow-ups, the goal and the flush"
    );
}

#[tokio::test]
async fn boot_replays_a_settled_turns_tail_and_drops_the_rest() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-boot", "job-boot", "turn-boot", "none").await;
    let orch = test_orchestrator(db);
    exec(
        &orch,
        "UPDATE turns SET state = 'complete' WHERE id = 'turn-boot';
         INSERT INTO turns (id, session_id, job_id, run_id, sequence, state, start_reason, end_reason, created_at, updated_at)
           VALUES ('turn-cut','sess-attn','job-boot','run-boot',2,'interrupted','user_message','host_restart',2,2);
         INSERT INTO turn_end_tails_owed (turn_id, job_id, run_id, owed_at_ms) VALUES
           ('turn-boot','job-boot','run-boot', CAST(strftime('%s','now') AS INTEGER) * 1000),
           ('turn-cut','job-boot','run-boot', CAST(strftime('%s','now') AS INTEGER) * 1000),
           ('turn-gone','job-boot','run-boot', 1);",
    );
    let mut completions = orch.run_completions.subscribe();

    let replay = replay_owed_turn_end_tails(&orch);
    wait_idle(&orch).await;

    assert_eq!(
        replay,
        OwedReplay {
            replayed: 1,
            dropped_unsettled: 1,
            dropped_stale: 1,
        }
    );
    assert_eq!(completions.try_recv().ok().as_deref(), Some("run-boot"));
    assert!(owed_markers(&orch).is_empty());
}

#[tokio::test]
async fn a_slow_tail_is_recorded_with_every_step() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-slow", "job-slow", "turn-slow", "none").await;
    let orch = test_orchestrator(db);
    let order = TailOrder::settled_now("run-slow", Some("job-slow".into()), None);

    // From the sink's buffer while it has no journal, else from its rows.
    let slow = |orch: &Orchestrator| -> Vec<(u64, serde_json::Value)> {
        let events = orch.fleet.runner_events();
        let mut found: Vec<_> = events
            .recent()
            .into_iter()
            .filter(|event| event.kind == RunnerEventKind::TurnEndTailSlow)
            .map(|event| (event.occurred_at_ms, event.detail))
            .collect();
        if events.journal_state().attached {
            assert!(events.flush(Duration::from_secs(10)));
            let db = orch.db.local.clone();
            found = run_db_blocking(move || async move {
                db.query_all(
                    "SELECT occurred_at_ms, detail_json FROM runner_events
                      WHERE kind = 'turn_end_tail_slow'",
                    (),
                    |row| {
                        Ok((
                            row.i64(0)? as u64,
                            serde_json::from_str(&row.text(1)?).unwrap(),
                        ))
                    },
                )
                .await
                .map_err(|error| error.to_string())
            })
            .unwrap();
        }
        found
    };
    orch.turn_end_tails.submit(&orch, order.clone());
    assert!(slow(&orch).is_empty(), "a fast tail records nothing");

    orch.turn_end_tails.set_slow_threshold_ms(0);
    orch.turn_end_tails.submit(&orch, order.clone());
    let rows = slow(&orch);
    assert_eq!(rows.len(), 1);
    let (occurred_at_ms, detail) = &rows[0];
    assert_eq!(detail["outcome"], "completed");
    assert_eq!(detail["job_id"], "job-slow");
    let timed: Vec<&str> = detail["steps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|step| step["step"].as_str().unwrap())
        .collect();
    for step in [
        "turn_end_checks",
        "recompute",
        "missing_return",
        "missing_handoff",
        "operator_command_nudge",
        "goal_reconcile",
        "idle_flush",
        "parent_resume",
        "completion_broadcast",
        "call_child_reap",
    ] {
        assert!(timed.contains(&step), "{step} is timed");
    }
    assert_eq!(*occurred_at_ms, order.settled_at_ms);
}
