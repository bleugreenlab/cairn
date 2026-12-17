use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

const HOUR: i64 = 60 * 60 * 1000;
/// A wall-clock instant the tests start from.
const T0: i64 = 1_800_000_000_000;

fn ms(millis: i64) -> Duration {
    Duration::from_millis(millis as u64)
}

/// The runner store at `root`, as a boot opens it.
async fn boot(root: &std::path::Path) -> LocalDb {
    LocalDb::open_migrated_for_test(root.join("orch.db"))
        .await
        .unwrap()
}

async fn stored(db: &LocalDb) -> Option<i64> {
    db.query_opt(
        "SELECT next_due_unix_ms FROM main_cadence_backstop",
        (),
        |row| row.i64(0),
    )
    .await
    .unwrap()
}

/// The first boot stores a deadline one interval out; later boots wait only
/// the remainder and never sweep early; the exact deadline sweeps; and a
/// downtime of many intervals sweeps once and schedules from the sweep.
#[tokio::test]
async fn the_deadline_survives_restarts_and_an_overdue_one_sweeps_once() {
    let root = tempfile::tempdir().unwrap();
    let sweeps = &AtomicUsize::new(0);
    let sweep = move || async move {
        sweeps.fetch_add(1, Ordering::SeqCst);
        Ok::<_, String>(())
    };
    {
        let db = boot(root.path()).await;
        assert_eq!(stored(&db).await, None);
        assert_eq!(
            step(&db, T0, sweep).await.unwrap(),
            Step::Wait(BACKSTOP_INTERVAL)
        );
        assert_eq!(stored(&db).await, Some(T0 + 2 * HOUR));
    }
    for (now, left) in [(T0 + HOUR, HOUR), (T0 + 2 * HOUR - 1, 1)] {
        let db = boot(root.path()).await;
        assert_eq!(step(&db, now, sweep).await.unwrap(), Step::Wait(ms(left)));
        assert_eq!(
            stored(&db).await,
            Some(T0 + 2 * HOUR),
            "a boot never resets it"
        );
    }
    assert_eq!(
        sweeps.load(Ordering::SeqCst),
        0,
        "no sweep before the deadline"
    );
    {
        let db = boot(root.path()).await;
        assert_eq!(step(&db, T0 + 2 * HOUR, sweep).await.unwrap(), Step::Swept);
        assert_eq!(stored(&db).await, Some(T0 + 4 * HOUR));
        assert_eq!(
            step(&db, T0 + 2 * HOUR, sweep).await.unwrap(),
            Step::Wait(BACKSTOP_INTERVAL)
        );
    }
    assert_eq!(sweeps.load(Ordering::SeqCst), 1);
    // Down for thirteen intervals: one sweep, then a whole interval's wait.
    let db = boot(root.path()).await;
    let woke = T0 + 30 * HOUR;
    assert_eq!(step(&db, woke, sweep).await.unwrap(), Step::Swept);
    assert_eq!(stored(&db).await, Some(woke + 2 * HOUR));
    assert_eq!(
        step(&db, woke + 1, sweep).await.unwrap(),
        Step::Wait(ms(2 * HOUR - 1))
    );
    assert_eq!(
        sweeps.load(Ordering::SeqCst),
        2,
        "no replay of missed ticks"
    );
}

/// A sweep that could not enumerate every project leaves the deadline where
/// it was, so the next look sweeps again.
#[tokio::test]
async fn a_failed_enumeration_keeps_the_deadline_due() {
    let root = tempfile::tempdir().unwrap();
    let db = boot(root.path()).await;
    step(&db, T0, || async { Ok(()) }).await.unwrap();
    let due = T0 + 2 * HOUR;
    let failed = step(&db, due, || async {
        Err::<(), _>("the project scan failed".to_string())
    })
    .await;
    assert_eq!(failed, Err("the project scan failed".to_string()));
    assert_eq!(stored(&db).await, Some(due));
    assert_eq!(
        step(&db, due + 5, || async { Ok(()) }).await.unwrap(),
        Step::Swept
    );
    assert_eq!(stored(&db).await, Some(due + 5 + 2 * HOUR));
}

/// A wall clock that went back never stretches the interval.
#[tokio::test]
async fn a_deadline_beyond_one_interval_is_pulled_in() {
    let root = tempfile::tempdir().unwrap();
    let db = boot(root.path()).await;
    step(&db, T0, || async { Ok(()) }).await.unwrap();
    let back = T0 - 10 * HOUR;
    assert_eq!(
        step(&db, back, || async { Ok(()) }).await.unwrap(),
        Step::Wait(BACKSTOP_INTERVAL)
    );
    assert_eq!(stored(&db).await, Some(back + 2 * HOUR));
}

async fn orchestrator(root: &tempfile::TempDir) -> Orchestrator {
    let db = Arc::new(boot(root.path()).await);
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(root.path().join("search")).unwrap(),
    );
    Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(db, search)),
        Arc::new(
            cairn_core_base::services::testing::TestServicesBuilder::new()
                .with_process(cairn_core_base::services::testing::RecordingProcessSpawner::new())
                .build(),
        ),
        root.path().to_path_buf(),
        crate::surface_testing::surface_ports(),
    )
    .build()
}

async fn until_finished(orch: &Orchestrator) {
    for _ in 0..200 {
        let finished = orch
            .main_cadence
            .lock()
            .unwrap()
            .backstop
            .as_ref()
            .is_some_and(|loop_| loop_.is_finished());
        if finished {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the backstop loop did not exit");
}

/// The getter reads the real loop: false before it starts, true once its
/// deadline is stored and it is live, false once it has exited or the runner
/// is stopping, and a second start never runs a second loop.
#[tokio::test]
async fn the_getter_follows_the_live_loop() {
    let root = tempfile::tempdir().unwrap();
    let orch = orchestrator(&root).await;
    assert!(!orch.main_cadence_backstop_wired());
    let before = now_ms();
    start(&orch).await;
    assert!(orch.main_cadence_backstop_wired());
    let due = stored(&orch.db.local)
        .await
        .expect("started with a deadline");
    assert!(due >= before + 2 * HOUR);
    let id = |orch: &Orchestrator| {
        orch.main_cadence
            .lock()
            .unwrap()
            .backstop
            .as_ref()
            .unwrap()
            .id()
    };
    let first = id(&orch);
    start(&orch).await;
    assert_eq!(id(&orch), first, "a live loop is never replaced");
    assert_eq!(stored(&orch.db.local).await, Some(due));

    orch.main_cadence
        .lock()
        .unwrap()
        .backstop
        .as_ref()
        .unwrap()
        .abort();
    until_finished(&orch).await;
    assert!(!orch.main_cadence_backstop_wired(), "an exited loop");
    start(&orch).await;
    assert_ne!(id(&orch), first, "an exited loop is restarted");
    assert!(orch.main_cadence_backstop_wired());

    orch.fleet.begin_runner_shutdown();
    assert!(!orch.main_cadence_backstop_wired(), "a stopping runner");
    until_finished(&orch).await;
}

const TABLE: &str = "CREATE TABLE main_cadence_backstop (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    next_due_unix_ms INTEGER NOT NULL
)";

/// How often [`schedule`] retries in these tests.
const QUICK: Duration = Duration::from_millis(10);

async fn eventually(what: &str, mut done: impl AsyncFnMut() -> bool) {
    for _ in 0..500 {
        if done().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{what}");
}

/// A sweep whose next deadline cannot be stored has the write retried, never
/// the sweep, and the write lands once the store accepts it.
#[tokio::test]
async fn a_failed_advance_retries_the_write_never_the_sweep() {
    let root = tempfile::tempdir().unwrap();
    let db = &boot(root.path()).await;
    step(db, T0, || async { Ok(()) }).await.unwrap();
    let sweeps = &AtomicUsize::new(0);
    // The sweep takes the table away, so storing the next deadline fails.
    let sweep = move || async move {
        if sweeps.fetch_add(1, Ordering::SeqCst) == 0 {
            db.execute_batch("DROP TABLE main_cadence_backstop")
                .await
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    };
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let control = async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            sweeps.load(Ordering::SeqCst),
            1,
            "failed writes never re-sweep"
        );
        db.execute_batch(TABLE).await.unwrap();
        eventually("the retried write landed", async || {
            stored(db).await == Some(T0 + 4 * HOUR)
        })
        .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(sweeps.load(Ordering::SeqCst), 1, "one sweep per deadline");
        stop.send(()).unwrap();
    };
    tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(
            schedule(
                db,
                || T0 + 2 * HOUR,
                sweep,
                |next| set_deadline(db, next),
                QUICK,
                async {
                    stopped.await.ok();
                }
            ),
            control,
        )
    })
    .await
    .expect("the loop returns once stopped");
}

/// Shutdown ends the loop while it is retrying a deadline write.
#[tokio::test]
async fn shutdown_interrupts_the_advance_retry() {
    let root = tempfile::tempdir().unwrap();
    let db = &boot(root.path()).await;
    step(db, T0, || async { Ok(()) }).await.unwrap();
    let sweeps = &AtomicUsize::new(0);
    let sweep = move || async move {
        sweeps.fetch_add(1, Ordering::SeqCst);
        db.execute_batch("DROP TABLE IF EXISTS main_cadence_backstop")
            .await
            .map_err(|error| error.to_string())
    };
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let control = async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        stop.send(()).unwrap();
    };
    tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(
            schedule(
                db,
                || T0 + 2 * HOUR,
                sweep,
                |next| set_deadline(db, next),
                QUICK,
                async {
                    stopped.await.ok();
                }
            ),
            control,
        )
    })
    .await
    .expect("a stop during the write retry ends the loop");
    assert_eq!(sweeps.load(Ordering::SeqCst), 1);
}

/// A runner that boots past its stored deadline reaches the production
/// handoff: while the project scan fails the deadline stays due and nothing
/// is armed, and once the scan succeeds every project is armed and the
/// deadline advances.
#[tokio::test]
async fn an_overdue_runner_arms_every_project_through_the_production_scan() {
    let root = tempfile::tempdir().unwrap();
    {
        let db = boot(root.path()).await;
        step(&db, T0, || async { Ok(()) }).await.unwrap();
    }
    let orch = &orchestrator(&root).await;
    let db = &orch.db.local;
    assert_eq!(stored(db).await, Some(T0 + 2 * HOUR), "the reopened store");
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
           VALUES('p','w','Project','cairn','/absent/repo','main',1,1);",
    )
    .await
    .unwrap();
    db.execute_batch("ALTER TABLE projects RENAME TO projects_hidden")
        .await
        .unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let control = async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            stored(db).await,
            Some(T0 + 2 * HOUR),
            "a failed scan keeps the deadline due"
        );
        assert!(orch.main_cadence.lock().unwrap().in_flight("p").is_none());
        db.execute_batch("ALTER TABLE projects_hidden RENAME TO projects")
            .await
            .unwrap();
        eventually("the scan armed the project and advanced", async || {
            stored(db).await == Some(T0 + 4 * HOUR)
        })
        .await;
        let flight = orch.main_cadence.lock().unwrap().in_flight("p");
        assert!(
            flight.is_some_and(|flight| flight.resolving.is_some()),
            "the project's arm is resolving"
        );
        stop.send(()).unwrap();
    };
    tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(
            schedule(
                db,
                || T0 + 2 * HOUR,
                || arm_all_current(orch, Trigger::ScheduledBackstop.into()),
                |next| set_deadline(db, next),
                QUICK,
                async {
                    stopped.await.ok();
                },
            ),
            control,
        )
    })
    .await
    .expect("the loop returns once stopped");
}

/// Shutdown ends the loop while a retried deadline write is still pending,
/// not only between attempts.
#[tokio::test]
async fn shutdown_interrupts_a_pending_advance_write() {
    let root = tempfile::tempdir().unwrap();
    let db = &boot(root.path()).await;
    step(db, T0, || async { Ok(()) }).await.unwrap();
    let sweeps = &AtomicUsize::new(0);
    let writes = &AtomicUsize::new(0);
    // The sweep takes the table away, so the step's own write fails and the
    // retry goes through `record`, whose write never returns.
    let sweep = move || async move {
        sweeps.fetch_add(1, Ordering::SeqCst);
        db.execute_batch("DROP TABLE IF EXISTS main_cadence_backstop")
            .await
            .map_err(|error| error.to_string())
    };
    let record = move |next: i64| {
        assert_eq!(next, T0 + 4 * HOUR, "the retry writes the same deadline");
        writes.fetch_add(1, Ordering::SeqCst);
        std::future::pending::<Result<(), String>>()
    };
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let control = async move {
        eventually("the retried write is in flight", async || {
            writes.load(Ordering::SeqCst) == 1
        })
        .await;
        stop.send(()).unwrap();
    };
    tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(
            schedule(db, || T0 + 2 * HOUR, sweep, record, QUICK, async {
                stopped.await.ok();
            }),
            control,
        )
    })
    .await
    .expect("a stop with a write pending ends the loop");
    assert_eq!(sweeps.load(Ordering::SeqCst), 1, "no re-sweep");
    assert_eq!(writes.load(Ordering::SeqCst), 1);
}
