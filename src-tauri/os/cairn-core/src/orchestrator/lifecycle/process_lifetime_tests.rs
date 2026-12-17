use super::process_lifetime::TASK_RETURN_GRACE_SECS;
use super::review_push_tests::{attach_build_topology, NodeRole};
use super::warm_completion_tests::test_orchestrator;
use super::{retire_unowned_idle, sweep_process_lifetimes, NotRetired, RetireCause, RetireGrounds};
use crate::agent_process::process::RunHandle;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{migrated_test_db, RowExt, TEST_PROJECT_SQL};
use std::time::{Duration, Instant};

async fn fixture(
    name: &str,
    backend: &str,
    session_status: &str,
    job_status: &str,
) -> Orchestrator {
    let db = migrated_test_db(name).await;
    db.execute_batch(&format!(
        "{TEST_PROJECT_SQL}
         INSERT INTO jobs (id, project_id, status, current_session_id, created_at, updated_at)
           VALUES ('job', 'project', '{job_status}', 'session', 1, 1);
         INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
           VALUES ('session', 'job', '{backend}', '{session_status}', 1, 1, 1);
         INSERT INTO runs (id, job_id, session_id, status, created_at, updated_at)
           VALUES ('run', 'job', 'session', 'live', 1, 1);"
    ))
    .await
    .unwrap();
    test_orchestrator(db)
}

fn register(orch: &Orchestrator, idle_secs: u64) {
    let mut handle = RunHandle::test_handle(Some("session"), Some("job"));
    handle.transition_to_warm();
    handle.last_activity = Instant::now() - Duration::from_secs(idle_secs);
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run".into(), handle);
}

async fn run_state(orch: &Orchestrator) -> (String, Option<String>) {
    orch.db
        .local
        .query_opt(
            "SELECT status, exit_reason FROM runs WHERE id='run'",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn process_lifetime_closed_and_cancelled_record_deliberate_exits() {
    for (session, job, reason) in [
        ("closed", "running", "session_closed"),
        ("open", "cancelled", "job_cancelled"),
    ] {
        let orch = fixture("lifetime-closed-cancelled", "other", session, job).await;
        register(&orch, 0);
        sweep_process_lifetimes(&orch);
        assert!(!orch.process_state.is_warm("run"), "{reason}");
        assert_eq!(
            run_state(&orch).await,
            ("exited".into(), Some(reason.into()))
        );
    }
}

/// A yielded head turn, as a park leaves it, and the owner rows that may stand
/// behind it. Each owner is seeded beside the same yielded turn so the turn
/// itself is never what decides.
const YIELDED_TURN: &str = "INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, yield_reason, start_reason, created_at, updated_at)
     VALUES ('turn', 'job', 'session', 'run', 1, 'yielded', 'wait', 'initial', 1, 1);";

fn owner_rows(owner: &str) -> &'static str {
    match owner {
        "parked_wait" => "INSERT INTO agent_waits (id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id, condition_json, state, created_at)
             VALUES ('wait', 'job', 'run', 'session', 'turn', 'tool', '{}', 'pending', 1);",
        "resolving_wait" => "INSERT INTO agent_waits (id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id, condition_json, state, created_at)
             VALUES ('wait', 'job', 'run', 'session', 'turn', 'tool', '{}', 'resolving', 1);",
        "inline_hold" => "INSERT INTO agent_waits (id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id, condition_json, state, created_at, hold)
             VALUES ('wait', 'job', 'run', 'session', 'turn', 'tool', '{}', 'pending', 1, 'inline');",
        "permission" => "INSERT INTO permission_requests (id, run_id, tool_use_id, tool_name, tool_input, status, created_at, turn_id, job_id)
             VALUES ('permission', 'run', 'tool', 'Bash', '{}', 'pending', 1, 'turn', 'job');",
        "question" => "INSERT INTO prompts (id, run_id, questions, created_at, turn_id, job_id)
             VALUES ('prompt', 'run', '[]', 1, 'turn', 'job');",
        "child" => "INSERT INTO jobs (id, project_id, status, parent_job_id, created_at, updated_at)
             VALUES ('child', 'project', 'running', 'job', 1, 1);",
        "detached_batch" => "INSERT INTO run_batch_detached (request_id, job_id, run_id, state, reason, created_ms)
             VALUES ('batch', 'job', 'run', 'running', 'test', 1);",
        "parked_batch" => "INSERT INTO run_batch_detached (request_id, job_id, run_id, state, reason, created_ms, holds_branch)
             VALUES ('batch', 'job', 'run', 'parked', 'test', 1, 0);",
        // Settled rows own nothing: they are the history every live job carries.
        "settled" => "INSERT INTO agent_waits (id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id, condition_json, state, created_at)
             VALUES ('wait', 'job', 'run', 'session', 'turn', 'tool', '{}', 'resolved', 1);
           INSERT INTO turns (id, job_id, session_id, run_id, sequence, predecessor_id, state, start_reason, created_at, updated_at)
             VALUES ('successor', 'job', 'session', 'run', 2, 'turn', 'complete', 'wait_resolved', 2, 2);
           INSERT INTO permission_requests (id, run_id, tool_use_id, tool_name, tool_input, status, created_at, turn_id, job_id)
             VALUES ('permission', 'run', 'tool', 'Bash', '{}', 'denied', 1, 'turn', 'job');
           INSERT INTO prompts (id, run_id, questions, created_at, turn_id, job_id, withdrawn_at)
             VALUES ('prompt', 'run', '[]', 1, 'turn', 'job', 2);
           INSERT INTO jobs (id, project_id, status, parent_job_id, created_at, updated_at)
             VALUES ('child', 'project', 'complete', 'job', 1, 1);
           INSERT INTO run_batch_detached (request_id, job_id, run_id, state, reason, created_ms)
             VALUES ('batch', 'job', 'run', 'settled', 'test', 1);",
        _ => "",
    }
}

async fn seed_yield(orch: &Orchestrator, owner: &str) {
    orch.db
        .local
        .execute_batch(&format!("{YIELDED_TURN} {}", owner_rows(owner)))
        .await
        .unwrap();
}

async fn swept(orch: &Orchestrator) -> Option<String> {
    sweep_process_lifetimes(orch);
    if orch.process_state.is_warm("run") {
        assert_eq!(run_state(orch).await, ("live".into(), None));
        return None;
    }
    let (status, reason) = run_state(orch).await;
    assert_eq!(status, "exited");
    reason
}

/// Work held in the process, or about to enter it, keeps the process past the
/// horizon and against closure and cancellation: a pending turn (a delivery
/// awaiting launch), a running turn, and a `run` call held open on its socket.
#[tokio::test(flavor = "multi_thread")]
async fn process_lifetime_in_process_owners_outrank_closure_and_the_horizon() {
    for (session, job) in [("closed", "cancelled"), ("open", "running")] {
        for state in ["pending", "running"] {
            let orch = fixture("lifetime-live-turn", "claude", session, job).await;
            orch.db.local.execute(
                "INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
                 VALUES ('turn', 'job', 'session', 'run', 1, ?1, 'initial', 1, 1)", (state,)
            ).await.unwrap();
            register(&orch, 7200);
            assert_eq!(swept(&orch).await, None, "{state} turn: {session} session");
        }
        let orch = fixture("lifetime-inline-hold", "claude", session, job).await;
        seed_yield(&orch, "inline_hold").await;
        register(&orch, 7200);
        assert_eq!(swept(&orch).await, None, "inline hold: {session} session");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn process_lifetime_launch_lock_protects_closed_session() {
    let orch = fixture("lifetime-locked", "claude", "closed", "running").await;
    register(&orch, 0);
    let lock = orch.job_launch_lock("job");
    let guard = lock.lock().unwrap();
    sweep_process_lifetimes(&orch);
    assert!(orch.process_state.is_warm("run"));
    drop(guard);
    sweep_process_lifetimes(&orch);
    assert_eq!(
        run_state(&orch).await,
        ("exited".into(), Some("session_closed".into()))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn process_lifetime_idle_fallback_and_unknown_backend() {
    for (backend, idle, stopped) in [
        ("claude", 3500, false),
        ("claude", 3600, true),
        ("codex", 1700, false),
        ("codex", 1800, true),
        ("other", 7200, false),
    ] {
        let orch = fixture("lifetime-idle", backend, "open", "running").await;
        register(&orch, idle);
        sweep_process_lifetimes(&orch);
        assert_eq!(
            !orch.process_state.is_warm("run"),
            stopped,
            "{backend} {idle}"
        );
        if stopped {
            assert_eq!(
                run_state(&orch).await,
                ("exited".into(), Some("cache_horizon_idle".into()))
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn process_lifetime_missing_facts_preserve_process() {
    let orch = fixture("lifetime-missing-facts", "claude", "closed", "running").await;
    register(&orch, 7200);
    orch.db
        .local
        .execute("DELETE FROM sessions WHERE id='session'", ())
        .await
        .unwrap();
    sweep_process_lifetimes(&orch);
    assert!(orch.process_state.is_warm("run"));
    assert_eq!(run_state(&orch).await.0, "live");
}

#[test]
fn process_lifetime_periodic_wiring_precedes_warm_trim() {
    let source = include_str!("../mod.rs");
    let start = source.find("pub fn spawn_process_sweep").unwrap();
    let source = &source[start..];
    let watchdog = source.find("sweep_stranded_watchdog_jobs(&orch)").unwrap();
    let sweep = source.find("sweep_process_lifetimes(&orch)").unwrap();
    let trim = source.find("orch.collect_warm(").unwrap();
    assert!(watchdog < sweep && sweep < trim);
}

#[tokio::test(flavor = "multi_thread")]
async fn process_lifetime_active_occupancies_are_never_candidates() {
    for occupancy in ["busy", "serving", "awaiting"] {
        let orch = fixture("lifetime-occupancy", "claude", "closed", "cancelled").await;
        register(&orch, 7200);
        match occupancy {
            "busy" => {
                assert!(orch.process_state.transition_to_active("run"));
            }
            "serving" => {
                assert!(orch.process_state.begin_turn("run", "turn"));
            }
            _ => {
                assert!(orch.process_state.begin_turn("run", "turn"));
                assert!(orch.process_state.yield_for_host("run", "turn"));
            }
        }
        let before = orch.process_state.get_occupancy("run");
        sweep_process_lifetimes(&orch);
        assert_eq!(
            orch.process_state.get_occupancy("run"),
            before,
            "{occupancy}"
        );
        assert_eq!(run_state(&orch).await.0, "live");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn process_lifetime_provider_request_predicate_and_horizon() {
    for (backend, age, stops) in [
        ("claude", 3599, false),
        ("claude", 3600, true),
        ("codex", 1799, false),
        ("codex", 1800, true),
        ("other", 7200, false),
    ] {
        let orch = fixture("lifetime-request", backend, "open", "running").await;
        // Clock is injected by test_orchestrator and returns zero. Newer events
        // with no usage or nested tool usage must not refresh the provider cache.
        orch.db.local.execute_script(format!(
            "INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,created_at,input_tokens)
               VALUES('provider','run','session',1,-{age},'assistant','{{}}',-{age},0);
             INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,created_at)
               VALUES('no-usage','run','session',2,-1,'assistant','{{}}',-1);
             INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,created_at,output_tokens,parent_tool_use_id)
               VALUES('nested','run','session',3,-1,'assistant','{{}}',-1,1,'tool');"
        )).await.unwrap();
        register(&orch, 0);
        sweep_process_lifetimes(&orch);
        assert_eq!(
            !orch.process_state.is_warm("run"),
            stops,
            "{backend} age {age}"
        );
        if stops {
            assert_eq!(
                run_state(&orch).await,
                ("exited".into(), Some("cache_horizon_idle".into()))
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn process_lifetime_rechecks_facts_after_candidate_snapshot() {
    for change in ["turn", "request"] {
        let mut orch = fixture(
            "lifetime-recheck",
            "codex",
            if change == "turn" { "closed" } else { "open" },
            "running",
        )
        .await;
        if change == "request" {
            orch.db.local.execute_script(
                "INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,created_at,input_tokens)
                 VALUES('old','run','session',1,1,'assistant','{}',1,1);"
            ).await.unwrap();
        }
        register(&orch, 7200);
        let db = orch.db.local.clone();
        let mut clock = cairn_core_base::services::testing::MockClock::new();
        clock.expect_now().times(1).returning(move || {
            let db = db.clone();
            cairn_core_base::storage::run_db_blocking(move || async move {
                let sql = if change == "turn" {
                    "INSERT INTO turns(id,job_id,session_id,run_id,sequence,state,start_reason,created_at,updated_at)
                     VALUES('turn','job','session','run',1,'pending','initial',1,1)"
                } else {
                    "INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,created_at,input_tokens)
                     VALUES('fresh','run','session',2,10000,'assistant','{}',10000,1)"
                };
                db.execute(sql, ()).await.map_err(|e| e.to_string())?;
                Ok::<_, String>(())
            }).unwrap();
            10000
        });
        orch.services = std::sync::Arc::new(
            cairn_core_base::services::testing::TestServicesBuilder::new()
                .with_clock(clock)
                .build(),
        );
        sweep_process_lifetimes(&orch);
        assert!(
            orch.process_state.is_warm("run"),
            "{change} arrived after the initial read"
        );
        assert_eq!(run_state(&orch).await.0, "live");
    }
}

struct ObservedChild(std::sync::Arc<std::sync::atomic::AtomicBool>);

impl cairn_core_base::services::ChildProcess for ObservedChild {
    fn id(&self) -> u32 {
        i32::MAX as u32
    }
    fn take_stdout(&mut self) -> Option<Box<dyn std::io::BufRead + Send>> {
        None
    }
    fn take_stderr(&mut self) -> Option<Box<dyn std::io::BufRead + Send>> {
        None
    }
    fn take_stdin(&mut self) -> Option<Box<dyn std::io::Write + Send>> {
        None
    }
    fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        Ok(None)
    }
    fn kill(&mut self) -> std::io::Result<()> {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn process_lifetime_teardown_releases_admission_and_keeps_terminal() {
    use crate::agent_process::process::ProcessAdmissionClaim;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    let orch = fixture("lifetime-teardown", "codex", "closed", "running").await;
    orch.db.local.execute_script(
        r#"INSERT INTO job_terminals(id,job_id,session_id,command,status,created_at,slug)
             VALUES('terminal','job','terminal-session','sleep 100','running',1,'dev');
           INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at)
             VALUES('request','private-runtime','codex','ordinary:run','{"residentProcessUnits":1,"logicalStreamUnits":1}',0,1,'active','owner',7,9999999999,1,1);"#
    ).await.unwrap();
    let killed = Arc::new(AtomicBool::new(false));
    let child =
        Arc::new(Mutex::new(Some(Box::new(ObservedChild(killed.clone()))
            as Box<dyn cairn_core_base::services::ChildProcess>)));
    let mut handle = RunHandle::new(
        child.clone(),
        Arc::new(Mutex::new(None)),
        Some("session".into()),
        Some("job".into()),
    );
    handle.transition_to_warm();
    orch.process_state.prepare_admission_claim(
        "run".into(),
        ProcessAdmissionClaim {
            request_id: "request".into(),
            workspace_key: "private-runtime".into(),
            launch_key: "ordinary:run".into(),
            owner: "owner".into(),
            generation: 7,
        },
    );
    orch.process_state
        .register_process("run".into(), handle)
        .unwrap();

    sweep_process_lifetimes(&orch);

    assert!(killed.load(Ordering::SeqCst));
    assert!(child.lock().unwrap().is_none());
    assert!(orch
        .process_state
        .processes
        .lock()
        .unwrap()
        .get("run")
        .is_none());
    assert_eq!(orch.process_state.find_process_by_session("session"), None);
    assert_eq!(
        run_state(&orch).await,
        ("exited".into(), Some("session_closed".into()))
    );
    let admission = orch
        .db
        .local
        .query_opt_text(
            "SELECT state FROM runtime_admission_requests WHERE request_id='request'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(admission.as_deref(), Some("released"));
    let terminal = orch
        .db
        .local
        .query_opt_text("SELECT status FROM job_terminals WHERE id='terminal'", ())
        .await
        .unwrap();
    assert_eq!(terminal.as_deref(), Some("running"));
}

#[tokio::test(flavor = "multi_thread")]
async fn process_lifetime_failed_fact_query_preserves_process() {
    let orch = fixture("lifetime-query-failure", "claude", "closed", "running").await;
    register(&orch, 7200);
    orch.db
        .local
        .execute("DROP TABLE events", ())
        .await
        .unwrap();
    sweep_process_lifetimes(&orch);
    assert!(orch.process_state.is_warm("run"));
    assert_eq!(run_state(&orch).await.0, "live");
}

#[tokio::test(flavor = "multi_thread")]
async fn process_lifetime_exit_reason_write_failure_still_finalizes() {
    let orch = fixture("lifetime-reason-failure", "other", "closed", "running").await;
    register(&orch, 0);
    orch.db
        .local
        .execute_script(
            "CREATE TRIGGER reject_exit_reason BEFORE UPDATE OF exit_reason ON runs
         BEGIN SELECT RAISE(FAIL, 'injected reason failure'); END;",
        )
        .await
        .unwrap();
    sweep_process_lifetimes(&orch);
    assert!(orch
        .process_state
        .processes
        .lock()
        .unwrap()
        .get("run")
        .is_none());
    assert_eq!(run_state(&orch).await, ("exited".into(), None));
}

/// A managed-CLI swap retires an idle provider process and only it: the
/// job's running terminal survives, and the run is recorded as retired by the
/// swap.
#[tokio::test(flavor = "multi_thread")]
async fn managed_swap_retires_an_idle_provider_and_keeps_its_terminal() {
    let orch = fixture("swap-retire", "claude", "open", "running").await;
    orch.db
        .local
        .execute_script(
            r#"INSERT INTO job_terminals(id,job_id,session_id,command,status,created_at,slug)
                 VALUES('terminal','job','terminal-session','sleep 100','running',1,'dev');"#,
        )
        .await
        .unwrap();
    register(&orch, 0);

    assert!(retire_unowned_idle(&orch, "run", RetireGrounds::CliReplaced).is_ok());

    assert!(!orch.process_state.is_warm("run"));
    assert_eq!(
        run_state(&orch).await,
        ("exited".into(), Some("managed_cli_swap".into()))
    );
    let terminal = orch
        .db
        .local
        .query_opt_text("SELECT status FROM job_terminals WHERE id='terminal'", ())
        .await
        .unwrap();
    assert_eq!(
        terminal.as_deref(),
        Some("running"),
        "the dev server keeps running"
    );
}

/// The swap never interrupts a process a message is bringing back to work:
/// one whose job a launch or resume holds is left alone, and so is one that
/// is no longer idle by the time the swap reaches it.
#[tokio::test(flavor = "multi_thread")]
async fn managed_swap_leaves_a_process_being_resumed_alone() {
    let orch = fixture("swap-held", "claude", "open", "running").await;
    register(&orch, 0);
    let lock = orch.job_launch_lock("job");
    let guard = lock.lock().unwrap();
    assert!(!retire_unowned_idle(&orch, "run", RetireGrounds::CliReplaced).is_ok());
    assert!(orch.process_state.is_warm("run"), "a held launch keeps it");
    drop(guard);

    // A resume took it out of warm between the swap's snapshot and its turn.
    let orch = fixture("swap-busy", "claude", "open", "running").await;
    let handle = RunHandle::test_handle(Some("session"), Some("job"));
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run".into(), handle);
    assert!(!retire_unowned_idle(&orch, "run", RetireGrounds::CliReplaced).is_ok());
    assert_eq!(run_state(&orch).await, ("live".into(), None));
    assert!(orch
        .process_state
        .processes
        .lock()
        .unwrap()
        .get("run")
        .is_some());
}

/// A managed-CLI swap leaves alone a process that holds a `run` call open on
/// its socket (an inline-hold wait), as the lifetime sweep does: the work is
/// in that process, so tearing it down would cut it.
#[tokio::test(flavor = "multi_thread")]
async fn managed_swap_leaves_a_process_holding_an_inline_run_alone() {
    let orch = fixture("swap-inline-hold", "codex", "open", "running").await;
    seed_yield(&orch, "inline_hold").await;
    register(&orch, 0);
    assert_eq!(
        retire_unowned_idle(&orch, "run", RetireGrounds::CliReplaced).map(|_| ()),
        Err(NotRetired::WorkInProcess)
    );
    assert!(orch.process_state.is_warm("run"), "the inline run keeps it");
    assert_eq!(run_state(&orch).await, ("live".into(), None));
}

fn with_collector(orch: &mut Orchestrator) {
    orch.warm_gc = Some(std::sync::Arc::new(
        crate::agent_process::gc::WarmProcessGC::new(6),
    ));
}

/// cairn/6440's eligibility is one rule: cairn/6514's work-in-process test
/// plus the warm collector's protection, both read under the launch lock. A
/// `run` held open inline and a pending turn keep the process; a live
/// delegated child is protected; a parked wait and a running detached batch
/// do not keep it, because each continues the job without this process.
#[tokio::test(flavor = "multi_thread")]
async fn pipe_pressure_release_is_the_owner_test_plus_the_collector_protection() {
    // The idle pipe budget's trim (cairn/9043) retires on the same rule and
    // differs only in the cause it records.
    for (grounds, reason) in [
        (RetireGrounds::PipePressure, "pipe_pressure_release"),
        (RetireGrounds::PipeBudget, "pipe_budget_idle"),
    ] {
        for (owner, expected) in [
            ("inline_hold", Err(NotRetired::WorkInProcess)),
            ("child", Err(NotRetired::Protected)),
            ("parked_wait", Ok(())),
            ("detached_batch", Ok(())),
        ] {
            let mut orch = fixture("pipe-release-fence", "claude", "open", "running").await;
            with_collector(&mut orch);
            seed_yield(&orch, owner).await;
            register(&orch, 0);
            let outcome = retire_unowned_idle(&orch, "run", grounds).map(|_| ());
            assert_eq!(outcome, expected, "{reason} {owner}");
            let expected_state = if expected.is_ok() {
                ("exited".to_string(), Some(reason.to_string()))
            } else {
                ("live".to_string(), None)
            };
            assert_eq!(run_state(&orch).await, expected_state, "{reason} {owner}");
            assert_eq!(
                orch.process_state.is_warm("run"),
                expected.is_err(),
                "{reason} {owner}"
            );
        }

        let mut orch = fixture("pipe-release-pending", "claude", "open", "running").await;
        with_collector(&mut orch);
        orch.db
            .local
            .execute(
                "INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
                 VALUES ('turn', 'job', 'session', 'run', 1, 'pending', 'initial', 1, 1)",
                (),
            )
            .await
            .unwrap();
        register(&orch, 0);
        assert_eq!(
            retire_unowned_idle(&orch, "run", grounds).map(|_| ()),
            Err(NotRetired::WorkInProcess),
            "{reason}: a delivery stamped into a pending turn keeps its process"
        );

        // A launch holding the job's lock keeps its process.
        let mut orch = fixture("pipe-release-launch", "claude", "open", "running").await;
        with_collector(&mut orch);
        register(&orch, 0);
        let lock = orch.job_launch_lock("job");
        let held = lock.try_lock().unwrap();
        assert_eq!(
            retire_unowned_idle(&orch, "run", grounds).map(|_| ()),
            Err(NotRetired::LaunchHeld),
            "{reason}"
        );
        drop(held);

        // Without a collector to ask, protection is unknown, and unknown
        // state never authorizes a stop.
        let orch = fixture("pipe-release-no-collector", "claude", "open", "running").await;
        register(&orch, 0);
        assert_eq!(
            retire_unowned_idle(&orch, "run", grounds).map(|_| ()),
            Err(NotRetired::Protected),
            "{reason}"
        );
        assert!(orch.process_state.is_warm("run"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn process_lifetime_resolution_retry_keeps_unconfirmed_child_and_typed_cause() {
    for reason in ["issue_merged", "issue_closed"] {
        let orch = fixture("lifetime-resolution-retry", "other", "closed", "cancelled").await;
        orch.db
            .local
            .execute(
                "UPDATE runs SET exit_reason = ?1 WHERE id = 'run'",
                (reason,),
            )
            .await
            .unwrap();
        let mut handle = RunHandle::test_handle(Some("session"), Some("job"));
        handle.transition_to_warm();
        let child = handle.child.clone();
        let poison = child.clone();
        assert!(std::thread::spawn(move || {
            let _guard = poison.lock().unwrap();
            panic!("injected unavailable child handle");
        })
        .join()
        .is_err());
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run".into(), handle);

        assert!(matches!(
            retire_unowned_idle(&orch, "run", RetireGrounds::Lifetime { now: 100 }),
            Err(NotRetired::TeardownFailed(_))
        ));
        assert_eq!(orch.process_state.has_process("run"), Some(true));
        assert_eq!(run_state(&orch).await, ("live".into(), Some(reason.into())));

        child.clear_poison();
        assert!(retire_unowned_idle(&orch, "run", RetireGrounds::Lifetime { now: 100 }).is_ok());
        assert_eq!(
            run_state(&orch).await,
            ("exited".into(), Some(reason.into()))
        );
        assert_ne!(orch.process_state.has_process("run"), Some(true));
    }
}

/// A top-level delivery builder resting Idle between turns, as the `build`
/// recipe's builder rests once its PR is open: its node wired to the PR node by
/// `publish`, its last turn complete, its `create-pr` written and the PR open,
/// and no wait, question or task outstanding.
async fn idle_delivery_builder(name: &str) -> Orchestrator {
    let orch = fixture(name, "claude", "open", "idle").await;
    orch.db
        .local
        .execute_batch(
            "INSERT INTO issues (id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES ('issue', 'project', 1, 'Issue', 'active', 'active', 'none', 1, 1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('execution', 'build', 'issue', 'project', 'running', 1, 1);
             INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('turn', 'job', 'session', 'run', 1, 'complete', 'initial', 1, 1);
             UPDATE jobs SET execution_id = 'execution', issue_id = 'issue', branch = 'b',
                             uri_segment = 'builder', node_name = 'builder',
                             delivery_lifecycle = 1, current_turn_id = 'turn'
              WHERE id = 'job';
             INSERT INTO artifacts (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
               VALUES ('handoff', 'job', 'create-pr', 1, '{}', 1, 'create-pr', 1, 1, 1);
             INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
               VALUES ('mr', 'job', 'project', 'issue', 'PR', 'b', 'main', 'open', 1, 1);",
        )
        .await
        .unwrap();
    attach_build_topology(&orch.db.local, "job", NodeRole::Builder).await;
    orch
}

/// The job's resting coordinates: its status, its session pointer, that
/// session's status, and its head turn.
async fn rest(orch: &Orchestrator) -> (String, Option<String>, String, Option<String>) {
    orch.db
        .local
        .query_opt(
            "SELECT j.status, j.current_session_id, s.status, j.current_turn_id
               FROM jobs j JOIN sessions s ON s.id = 'session'
              WHERE j.id = 'job'",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.opt_text(1)?,
                    row.text(2)?,
                    row.opt_text(3)?,
                ))
            },
        )
        .await
        .unwrap()
        .unwrap()
}

/// A top-level delivery builder is never a returned task, however long it
/// idles: past the task-return grace its process stays, and only the prefix
/// cache horizon or host pressure retires it. Retiring it ends the provider
/// process and nothing else: the job still rests Idle on its open session,
/// which its next delivery resumes.
#[tokio::test(flavor = "multi_thread")]
async fn an_idle_delivery_builder_retires_only_past_its_horizon_or_under_pressure() {
    let resting = (
        "idle".to_string(),
        Some("session".to_string()),
        "open".to_string(),
        Some("turn".to_string()),
    );

    // Twice the task-return grace, inside Claude's hour-long horizon.
    let orch = idle_delivery_builder("delivery-grace").await;
    register(&orch, 2 * TASK_RETURN_GRACE_SECS);
    assert_eq!(
        swept(&orch).await,
        None,
        "a top-level job never returns as a task"
    );
    assert_eq!(
        retire_unowned_idle(&orch, "run", RetireGrounds::Lifetime { now: 0 })
            .map(|retired| retired.cause),
        Err(NotRetired::NoCause)
    );
    assert!(orch.process_state.is_warm("run"));
    assert_eq!(rest(&orch).await, resting);

    // Past the horizon, on the lifetime sweep's own grounds.
    let orch = idle_delivery_builder("delivery-horizon").await;
    register(&orch, 3600);
    let retired = retire_unowned_idle(&orch, "run", RetireGrounds::Lifetime { now: 0 }).unwrap();
    assert_eq!(retired.cause, RetireCause::IdlePastHorizon);
    assert_eq!(
        (retired.job_id.as_str(), retired.session_id.as_str()),
        ("job", "session")
    );
    assert!(!orch.process_state.is_warm("run"));
    assert_eq!(
        run_state(&orch).await,
        ("exited".into(), Some("cache_horizon_idle".into()))
    );
    assert_eq!(
        rest(&orch).await,
        resting,
        "retiring the process leaves the job resting"
    );

    // The sweep reaches the same verdict by itself.
    let orch = idle_delivery_builder("delivery-horizon-sweep").await;
    register(&orch, 3600);
    assert_eq!(swept(&orch).await, Some("cache_horizon_idle".into()));
    assert_eq!(rest(&orch).await, resting);

    // Under pressure the warm collector does not protect it.
    for (grounds, cause, reason) in [
        (
            RetireGrounds::PipePressure,
            RetireCause::PipePressure,
            "pipe_pressure_release",
        ),
        (
            RetireGrounds::PipeBudget,
            RetireCause::PipeBudget,
            "pipe_budget_idle",
        ),
        (
            RetireGrounds::MemoryPressure,
            RetireCause::MemoryPressure,
            "warm_evict",
        ),
    ] {
        let mut orch = idle_delivery_builder("delivery-pressure").await;
        with_collector(&mut orch);
        register(&orch, 0);
        assert_eq!(
            retire_unowned_idle(&orch, "run", grounds).map(|retired| retired.cause),
            Ok(cause)
        );
        assert_eq!(
            run_state(&orch).await,
            ("exited".into(), Some(reason.into()))
        );
        assert_eq!(rest(&orch).await, resting, "{reason}");
    }
}
