//! The warm collector chooses what to evict from a snapshot and stops each
//! choice later, so every fence that protects a process is read again at the
//! stop: under the job's launch lock, taken without waiting. Each test reaches
//! into the gap between choice and stop through the collector's
//! `before_warm_eviction_stop` seam.

use super::warm_completion_tests::test_orchestrator;
use crate::agent_process::gc::{test_hooks, SpawnRoom, WarmProcessGC};
use crate::agent_process::memory::{StubMemoryProbe, SystemMemory};
use crate::agent_process::process::{ProcessAdmissionClaim, RunHandle};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{migrated_test_db, TEST_PROJECT_SQL};
use cairn_session::agent_process::gc::{
    memory_reserve, DEFAULT_SPAWN_RSS, DEFAULT_UNMEASURED_RSS, GIB, MIB,
};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TOTAL: u64 = 8 * GIB;

/// One job per name, each with an open session, a live run `r{name}` and a
/// running dev-server terminal.
async fn fixture(test: &str, names: &[&str]) -> Orchestrator {
    let db = migrated_test_db(test).await;
    let mut sql = TEST_PROJECT_SQL.to_string();
    for n in names {
        sql.push_str(&format!(
            "INSERT INTO jobs (id, project_id, status, current_session_id, created_at, updated_at)
               VALUES ('j{n}', 'project', 'running', 's{n}', 1, 1);
             INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('s{n}', 'j{n}', 'claude', 'open', 1, 1, 1);
             INSERT INTO runs (id, job_id, session_id, status, created_at, updated_at)
               VALUES ('r{n}', 'j{n}', 's{n}', 'live', 1, 1);
             INSERT INTO job_terminals (id, job_id, session_id, command, status, created_at, slug)
               VALUES ('t{n}', 'j{n}', 'terminal-{n}', 'sleep 100', 'running', 1, 'dev');"
        ));
    }
    db.execute_batch(&sql).await.unwrap();
    test_orchestrator(db)
}

/// Register `r{name}` warm, idle for `idle_secs`: the staler, the lower its
/// score and the earlier the collector takes it.
fn register_warm(orch: &Orchestrator, name: &str, idle_secs: u64) {
    let mut handle = RunHandle::test_handle(Some(&format!("s{name}")), Some(&format!("j{name}")));
    handle.transition_to_warm();
    handle.last_activity = Instant::now() - Duration::from_secs(idle_secs);
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register(format!("r{name}"), handle);
}

/// Measured memory short by exactly what `evictions` unmeasured warm
/// processes free: none is measurable, so each is credited the imputed RSS.
fn memory_pressure(orch: &mut Orchestrator, evictions: u64, spawn_room: u64) {
    let short = evictions * DEFAULT_UNMEASURED_RSS - 100 * MIB;
    let available = (memory_reserve(TOTAL) + spawn_room) - short;
    orch.warm_gc = Some(Arc::new(WarmProcessGC::with_probe(
        6,
        Arc::new(StubMemoryProbe::new(Some(SystemMemory {
            total: TOTAL,
            available,
        }))),
    )));
}

/// No measurable memory: the collector trims to `max_warm` by count.
fn count_cap(orch: &mut Orchestrator, max_warm: usize) {
    orch.warm_gc = Some(Arc::new(WarmProcessGC::with_probe(
        max_warm,
        Arc::new(StubMemoryProbe::new(None)),
    )));
}

/// Run `act` once per run, just before the collector stops it.
fn before_stop(
    orch: &Orchestrator,
    act: impl Fn(&Orchestrator, &str) + Send + Sync + 'static,
) -> test_hooks::HookGuard {
    let seen = Mutex::new(HashSet::<String>::new());
    let target = orch.clone();
    test_hooks::set(
        &orch.db.local,
        Arc::new(move |run_id: &str| {
            if seen.lock().unwrap().insert(run_id.to_string()) {
                act(&target, run_id);
            }
        }),
    )
}

fn exec(orch: &Orchestrator, sql: String) {
    let db = orch.db.local.clone();
    cairn_core_base::storage::run_db_blocking(move || async move {
        db.execute_batch(&sql)
            .await
            .map_err(|error| error.to_string())
    })
    .unwrap();
}

/// What a launch does to a warm process: it leaves warm and a turn runs in it.
fn launch_into(orch: &Orchestrator, name: &str) {
    orch.process_state.processes.lock().unwrap().register(
        format!("r{name}"),
        RunHandle::test_handle(Some(&format!("s{name}")), Some(&format!("j{name}"))),
    );
    exec(
        orch,
        format!(
            "INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
             VALUES ('turn-{name}', 'j{name}', 's{name}', 'r{name}', 1, 'running', 'initial', 1, 1)"
        ),
    );
}

/// A message stamped into a pending turn that awaits the process.
fn deliver_pending(orch: &Orchestrator, name: &str) {
    exec(
        orch,
        format!(
            "INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
             VALUES ('turn-{name}', 'j{name}', 's{name}', 'r{name}', 1, 'pending', 'initial', 1, 1)"
        ),
    );
}

/// A `run` call held open on the process's socket past its provider turn.
fn hold_inline_run(orch: &Orchestrator, name: &str) {
    exec(
        orch,
        format!(
            "INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, yield_reason, start_reason, created_at, updated_at)
               VALUES ('turn-{name}', 'j{name}', 's{name}', 'r{name}', 1, 'yielded', 'wait', 'initial', 1, 1);
             INSERT INTO agent_waits (id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id, condition_json, state, created_at, hold)
               VALUES ('wait-{name}', 'j{name}', 'r{name}', 's{name}', 'turn-{name}', 'tool', '{{}}', 'pending', 1, 'inline');"
        ),
    );
}

#[derive(Debug, PartialEq, Eq)]
struct Observed {
    run: (String, Option<String>),
    registered: bool,
    turns: Vec<String>,
    terminal: Option<String>,
    job: Option<String>,
    session: Option<String>,
}

async fn observe(orch: &Orchestrator, name: &str) -> Observed {
    let db = &orch.db.local;
    let text = |sql: &'static str| async move {
        db.query_opt_text(sql, (name.to_string(),)).await.unwrap()
    };
    let run = db
        .query_opt(
            "SELECT status, exit_reason FROM runs WHERE id = 'r' || ?1",
            (name.to_string(),),
            |row| {
                use cairn_core_base::storage::RowExt;
                Ok((row.text(0)?, row.opt_text(1)?))
            },
        )
        .await
        .unwrap()
        .unwrap();
    let turns = db
        .query_all(
            "SELECT state FROM turns WHERE job_id = 'j' || ?1 ORDER BY sequence",
            (name.to_string(),),
            |row| {
                use cairn_core_base::storage::RowExt;
                row.text(0)
            },
        )
        .await
        .unwrap();
    Observed {
        run,
        registered: orch.process_state.has_process(&format!("r{name}")) == Some(true),
        turns,
        terminal: text("SELECT status FROM job_terminals WHERE id = 't' || ?1").await,
        job: text("SELECT status FROM jobs WHERE id = 'j' || ?1").await,
        session: text("SELECT status FROM sessions WHERE id = 's' || ?1").await,
    }
}

/// The run, its process, its job and its terminal exactly as they were.
fn untouched(turns: &[&str]) -> Observed {
    Observed {
        run: ("live".into(), None),
        registered: true,
        turns: turns.iter().map(|turn| turn.to_string()).collect(),
        terminal: Some("running".into()),
        job: Some("running".into()),
        session: Some("open".into()),
    }
}

/// Only the provider process is gone: the run exited for memory, the job and
/// its session continue, and its dev server keeps running.
fn retired(turns: &[&str]) -> Observed {
    Observed {
        run: ("exited".into(), Some("warm_evict".into())),
        registered: false,
        ..untouched(turns)
    }
}

/// Run `collect` on its own thread inside this runtime, failing rather than
/// hanging if it never returns.
async fn bounded<T: Send + 'static>(collect: impl FnOnce() -> T + Send + 'static) -> T {
    let runtime = tokio::runtime::Handle::current();
    let (sent, received) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _entered = runtime.enter();
        let _ = sent.send(collect());
    });
    tokio::time::timeout(Duration::from_secs(20), received)
        .await
        .expect("the collector returned without waiting on a launch")
        .expect("the collector did not panic")
}

async fn collect(orch: &Orchestrator, spawn_room: SpawnRoom) -> Vec<String> {
    let collector = orch.clone();
    bounded(move || collector.collect_warm(spawn_room)).await
}

/// Two warm runs, `a` staler than `b`, under pressure one eviction relieves.
async fn two_candidates(test: &str) -> Orchestrator {
    let mut orch = fixture(test, &["a", "b"]).await;
    memory_pressure(&mut orch, 1, 0);
    register_warm(&orch, "a", 600);
    register_warm(&orch, "b", 60);
    orch
}

/// Whatever reaches the chosen run between choice and stop keeps it, and the
/// collector takes the next candidate in the same pass: a turn launched into
/// it, a delivery pending for it, a `run` held open inline, a resolution
/// response in flight, a delegated child started, and facts that no longer
/// read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_reaches_a_chosen_run_before_its_stop_keeps_it() {
    type Arrival = fn(&Orchestrator, &str);
    let cases: [(&str, Arrival, &[&str], Option<&str>); 6] = [
        ("launched", launch_into, &["running"], Some("open")),
        (
            "pending delivery",
            deliver_pending,
            &["pending"],
            Some("open"),
        ),
        ("inline run", hold_inline_run, &["yielded"], Some("open")),
        (
            "resolution response",
            |orch, name| {
                orch.resolution_responses
                    .lock()
                    .unwrap()
                    .insert(format!("r{name}"), None);
            },
            &[],
            Some("open"),
        ),
        (
            "delegated child",
            |orch, name| {
                exec(
                    orch,
                    format!(
                        "INSERT INTO jobs (id, project_id, status, parent_job_id, created_at, updated_at)
                         VALUES ('child', 'project', 'running', 'j{name}', 1, 1)"
                    ),
                )
            },
            &[],
            Some("open"),
        ),
        (
            "facts unreadable",
            |orch, name| exec(orch, format!("DELETE FROM sessions WHERE id = 's{name}'")),
            &[],
            None,
        ),
    ];
    // Compared whole, so a failure shows every arrival's outcome at once.
    let mut outcomes = Vec::new();
    let mut expected = Vec::new();
    for (arrival, arrive, turns, session) in cases {
        let orch = two_candidates("warm-evict-arrival").await;
        let _hook = before_stop(&orch, move |orch, run_id| {
            if run_id == "ra" {
                arrive(orch, "a");
            }
        });

        let evicted = collect(&orch, SpawnRoom::None).await;

        outcomes.push((
            arrival,
            evicted,
            observe(&orch, "a").await,
            observe(&orch, "b").await,
        ));
        expected.push((
            arrival,
            vec!["rb".to_string()],
            Observed {
                session: session.map(String::from),
                ..untouched(turns)
            },
            retired(&[]),
        ));
    }
    assert_eq!(outcomes, expected);
}

/// The count fallback (no measurable memory) and the explicit unit ceiling
/// skip a refused candidate the same way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn count_and_unit_eviction_move_past_a_refused_candidate() {
    let mut orch = fixture("warm-evict-count", &["a", "b"]).await;
    count_cap(&mut orch, 1);
    register_warm(&orch, "a", 600);
    register_warm(&orch, "b", 60);
    let _hook = before_stop(&orch, |orch, run_id| {
        if run_id == "ra" {
            launch_into(orch, "a");
        }
    });
    let evicted = collect(&orch, SpawnRoom::None).await;
    assert_eq!(observe(&orch, "a").await, untouched(&["running"]));
    assert_eq!(evicted, vec!["rb".to_string()]);
    assert_eq!(observe(&orch, "b").await, retired(&[]));

    let orch = two_candidates("warm-evict-unit").await;
    let _hook = before_stop(&orch, |orch, run_id| {
        if run_id == "ra" {
            launch_into(orch, "a");
        }
    });
    let holders: HashSet<String> = ["ra", "rb"].into_iter().map(String::from).collect();
    let collector = orch.clone();
    assert_eq!(
        bounded(move || collector.evict_one_warm_unit(&holders)).await,
        Some("rb".to_string())
    );
    assert_eq!(observe(&orch, "a").await, untouched(&["running"]));
    assert_eq!(observe(&orch, "b").await, retired(&[]));
}

/// A launch that takes the job's lock after the choice is not waited for:
/// the stop yields to it at once and the collector moves on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_launch_holding_the_lock_is_not_waited_for() {
    let orch = two_candidates("warm-evict-launch-lock").await;
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = Arc::new(Mutex::new(Some(released)));
    let _hook = before_stop(&orch, move |orch, run_id| {
        if run_id != "ra" {
            return;
        }
        let lock = orch.job_launch_lock("ja");
        let released = released.lock().unwrap().take().unwrap();
        let (held, holding) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _launch = lock.lock().unwrap();
            held.send(()).unwrap();
            // Bounded, so a collector that waits on the lock still returns.
            let _ = released.recv_timeout(Duration::from_secs(2));
        });
        holding.recv().unwrap();
    });

    let evicted = collect(&orch, SpawnRoom::None).await;
    release.send(()).ok();

    assert_eq!(observe(&orch, "a").await, untouched(&[]));
    assert_eq!(evicted, vec!["rb".to_string()]);
    assert_eq!(observe(&orch, "b").await, retired(&[]));
}

/// A spawn asks the collector for room while it holds its own job's launch
/// lock (ordinary admission takes it before the backend spawns). When the
/// least relevant warm run is that job's own, the stop yields to the held
/// lock instead of waiting on its own thread, and the next run is taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_spawn_holding_its_own_launch_lock_is_not_deadlocked() {
    let mut orch = fixture("warm-evict-spawn-lock", &["a", "b"]).await;
    memory_pressure(&mut orch, 1, DEFAULT_SPAWN_RSS);
    register_warm(&orch, "a", 600);
    register_warm(&orch, "b", 60);

    let spawning = orch.clone();
    let evicted = bounded(move || {
        let lock = spawning.job_launch_lock("ja");
        let _launch = lock.lock().unwrap();
        spawning.collect_warm(SpawnRoom::NextProcess)
    })
    .await;

    assert_eq!(evicted, vec!["rb".to_string()]);
    assert_eq!(observe(&orch, "a").await, untouched(&[]));
    assert_eq!(observe(&orch, "b").await, retired(&[]));
}

/// When every candidate is refused nothing is stopped and the spawn that
/// asked for room goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_candidate_refused_stops_nothing_and_the_spawn_proceeds() {
    let orch = two_candidates("warm-evict-all-refused").await;
    let _hook = before_stop(&orch, |orch, run_id| {
        launch_into(orch, &run_id[1..]);
    });
    let collector = orch.clone();
    assert!(bounded(move || collector.collect_warm_if_needed())
        .await
        .is_empty());
    assert_eq!(observe(&orch, "a").await, untouched(&["running"]));
    assert_eq!(observe(&orch, "b").await, untouched(&["running"]));
}

/// A retired run gives up its provider process and its admission claim and
/// nothing else.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retired_run_releases_its_admission_and_keeps_its_terminal() {
    let mut orch = fixture("warm-evict-retired", &["a"]).await;
    memory_pressure(&mut orch, 1, 0);
    admitted_warm(&orch, "a");

    assert_eq!(
        collect(&orch, SpawnRoom::None).await,
        vec!["ra".to_string()]
    );

    assert_eq!(observe(&orch, "a").await, retired(&[]));
    assert_eq!(
        admission_state(&orch, "a").await.as_deref(),
        Some("released")
    );
    assert_eq!(
        orch.db
            .local
            .query_opt_text("SELECT current_session_id FROM jobs WHERE id = 'ja'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("sa")
    );
}

/// A run whose stop failed is left live with no exit reason written, so the
/// next pass can retry it; the collector logs it and takes the next run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_teardown_leaves_the_run_live_and_moves_on() {
    let mut orch = fixture("warm-evict-teardown-failed", &["a", "b"]).await;
    memory_pressure(&mut orch, 1, 0);
    admitted_warm(&orch, "a");
    register_warm(&orch, "b", 0);
    // `a` was registered just now; a recent view puts `b` after it.
    orch.warm_gc.as_ref().unwrap().record_view("sb");
    orch.db
        .local
        .execute_script(
            "CREATE TRIGGER fail_process_release BEFORE UPDATE OF state ON runtime_admission_requests
             WHEN NEW.state = 'released' BEGIN SELECT RAISE(ABORT, 'injected release failure'); END;",
        )
        .await
        .unwrap();

    assert_eq!(
        collect(&orch, SpawnRoom::None).await,
        vec!["rb".to_string()]
    );

    assert_eq!(observe(&orch, "a").await, untouched(&[]));
    assert_eq!(admission_state(&orch, "a").await.as_deref(), Some("active"));
    assert_eq!(observe(&orch, "b").await, retired(&[]));
}

/// A resolution's retained run is finished by the resolution path, and its
/// resolution exit reason survives the eviction.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resolution_run_keeps_its_resolution_reason() {
    for reason in ["issue_merged", "issue_closed"] {
        let mut orch = fixture("warm-evict-resolution", &["a"]).await;
        memory_pressure(&mut orch, 1, 0);
        orch.db
            .local
            .execute(
                "UPDATE runs SET exit_reason = ?1 WHERE id = 'ra'",
                (reason,),
            )
            .await
            .unwrap();
        register_warm(&orch, "a", 600);

        assert_eq!(
            collect(&orch, SpawnRoom::None).await,
            vec!["ra".to_string()]
        );

        let observed = observe(&orch, "a").await;
        assert_eq!(
            (observed.run, observed.registered),
            (("exited".into(), Some(reason.into())), false),
            "{reason}"
        );
    }
}

/// A child that records, when it is killed, whether its job's launch lock is
/// held, and then reads as exited.
#[cfg(unix)]
struct LockWitness {
    launch: Arc<Mutex<()>>,
    held_at_kill: Arc<Mutex<Option<bool>>>,
    exited: bool,
}

#[cfg(unix)]
impl cairn_core_base::services::ChildProcess for LockWitness {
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
        use std::os::unix::process::ExitStatusExt;
        Ok(self.exited.then(|| std::process::ExitStatus::from_raw(0)))
    }
    fn kill(&mut self) -> std::io::Result<()> {
        *self.held_at_kill.lock().unwrap() = Some(self.launch.try_lock().is_err());
        self.exited = true;
        Ok(())
    }
}

/// A resolution run's process is stopped while the retire still holds its
/// job's launch lock, so a launch arriving after the idle check waits for the
/// stop instead of interleaving with it.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resolution_run_is_stopped_under_its_launch_lock() {
    let mut orch = fixture("warm-evict-resolution-fence", &["a"]).await;
    memory_pressure(&mut orch, 1, 0);
    orch.db
        .local
        .execute(
            "UPDATE runs SET exit_reason = 'issue_merged' WHERE id = 'ra'",
            (),
        )
        .await
        .unwrap();
    let held_at_kill = Arc::new(Mutex::new(None));
    let child = LockWitness {
        launch: orch.job_launch_lock("ja"),
        held_at_kill: held_at_kill.clone(),
        exited: false,
    };
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(Some(
            Box::new(child) as Box<dyn cairn_core_base::services::ChildProcess>
        ))),
        Arc::new(Mutex::new(None)),
        Some("sa".into()),
        Some("ja".into()),
    );
    handle.transition_to_warm();
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("ra".into(), handle);

    assert_eq!(
        collect(&orch, SpawnRoom::None).await,
        vec!["ra".to_string()]
    );

    assert_eq!(
        *held_at_kill.lock().unwrap(),
        Some(true),
        "the launch lock is held through the physical stop"
    );
    let observed = observe(&orch, "a").await;
    assert_eq!(
        (observed.run, observed.registered),
        (("exited".into(), Some("issue_merged".into())), false)
    );
}

/// Register `r{name}` warm under a dedicated-process admission claim whose
/// request is active.
fn admitted_warm(orch: &Orchestrator, name: &str) {
    exec(
        orch,
        format!(
            r#"INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at)
                 VALUES('request-{name}','private-runtime','claude','ordinary:r{name}','{{"residentProcessUnits":1,"logicalStreamUnits":1}}',0,1,'active','owner',7,9999999999,1,1);"#
        ),
    );
    orch.process_state.prepare_admission_claim(
        format!("r{name}"),
        ProcessAdmissionClaim {
            request_id: format!("request-{name}"),
            workspace_key: "private-runtime".into(),
            launch_key: format!("ordinary:r{name}"),
            owner: "owner".into(),
            generation: 7,
        },
    );
    orch.process_state
        .register_process(
            format!("r{name}"),
            RunHandle::test_handle(Some(&format!("s{name}")), Some(&format!("j{name}"))),
        )
        .unwrap();
    orch.process_state.transition_to_warm(&format!("r{name}"));
}

async fn admission_state(orch: &Orchestrator, name: &str) -> Option<String> {
    orch.db
        .local
        .query_opt_text(
            "SELECT state FROM runtime_admission_requests WHERE request_id = 'request-' || ?1",
            (name.to_string(),),
        )
        .await
        .unwrap()
}
