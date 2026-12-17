//! Sibling sessions of one execution ending their turns together.
//!
//! Every turn end recomputes its whole execution, so a fan-out of delegated
//! tasks, or the teardown of their warm sessions, is many concurrent sweeps of
//! one execution. These pin what that may cost: how many sweeps actually run,
//! how many write attempts they make, what they rewrite, and how many
//! statements one sweep prepares.
//!
//! Overlapping writers of one row do not abort at once here: the later one
//! waits in the engine on its connection's busy timeout until the earlier
//! commits. At this size the waits succeed, so the cost of N sweeps shows as
//! N sweeps serialized on each other's row locks, which `Host::sweeps` counts.
//! At production size (the bench's) the waits outlast the busy timeout and
//! surface as retried attempts.

use super::*;
use std::sync::Barrier;
use std::time::Instant;

const EXEC: &str = "exec";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Shape {
    /// Every sibling's turn has completed while its job still reads `running`,
    /// so each sweep has rows to write.
    FanOut,
    /// The execution and every job already read `complete`. The sessions are
    /// being torn down and no sweep has anything to write.
    Teardown,
}

/// One execution of `n` agent nodes with one job each, plus `n` context nodes
/// carrying `context_bytes` of content apiece (the inline task prompts that
/// make a real fan-out's snapshot large). Each job has one completed turn on an
/// exited run.
async fn seed_siblings(db: &LocalDb, n: usize, context_bytes: usize, shape: Shape) {
    let content = "x".repeat(context_bytes);
    let mut nodes = Vec::with_capacity(2 * n);
    for i in 0..n {
        nodes.push(node(&format!("agent-{i}"), "agent"));
        let mut context = node(&format!("context-{i}"), "context");
        context["contextConfig"] = serde_json::json!({ "content": content });
        nodes.push(context);
    }
    seed_execution(db, EXEC, nodes, vec![]).await;
    let (status, completed_at) = match shape {
        Shape::FanOut => ("running", "NULL"),
        Shape::Teardown => ("complete", "1"),
    };
    let mut script = String::new();
    for i in 0..n {
        script.push_str(&format!(
            "INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,status,node_name,uri_segment,started_at,created_at,updated_at,completed_at)
               VALUES('job-{i}','{EXEC}','agent-{i}','issue','p','{status}','agent-{i}','agent-{i}',1,1,1,{completed_at});
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('run-{i}','job-{i}','exited',2,3);
             INSERT INTO turns(id,session_id,job_id,run_id,sequence,state,start_reason,created_at,ended_at,updated_at)
               VALUES('turn-{i}','session-{i}','job-{i}','run-{i}',1,'complete','initial',2,3,3);
             UPDATE jobs SET current_turn_id='turn-{i}' WHERE id='job-{i}';\n"
        ));
    }
    db.execute_script(script).await.unwrap();
    if shape == Shape::Teardown {
        // Settle the issue's projection off the finished execution, then put
        // the execution's completion stamp back where the seed had it, so a
        // later restamp is visible.
        sweep_once(db).await;
        db.execute(
            "UPDATE executions SET status = 'complete', completed_at = 1 WHERE id = ?1",
            (EXEC,),
        )
        .await
        .unwrap();
    }
}

async fn sweep_once(db: &LocalDb) -> advancement::RecomputeOutcome {
    db.write(|conn| {
        Box::pin(async move {
            advancement::recompute_execution_jobs_conn(conn, EXEC, &HashSet::new()).await
        })
    })
    .await
    .unwrap()
}

async fn text(db: &LocalDb, sql: &str) -> String {
    db.query_one(sql.to_string(), (), |row| {
        use storage::RowExt;
        row.text(0)
    })
    .await
    .unwrap()
}

/// Every row stamp a sweep could move: each job's status and timestamps, and
/// the execution's status and completion stamp.
async fn stamps(db: &LocalDb) -> (String, String) {
    let jobs = text(
        db,
        "SELECT group_concat(id || ':' || status || ':' || updated_at || ':' || COALESCE(completed_at, ''), ',')
         FROM (SELECT * FROM jobs WHERE execution_id = 'exec' ORDER BY id)",
    )
    .await;
    let execution = text(
        db,
        "SELECT status || ':' || COALESCE(completed_at, '') FROM executions WHERE id = 'exec'",
    )
    .await;
    (jobs, execution)
}

/// `recompute_job` for every sibling at once, each from its own plain thread,
/// the way each backend's reader thread calls it at its session's EOF.
fn recompute_siblings_at_once(
    rt: &tokio::runtime::Runtime,
    runtime: &WorkflowRuntime,
    n: usize,
) -> Vec<Result<(), String>> {
    let barrier = Arc::new(Barrier::new(n));
    let threads: Vec<_> = (0..n)
        .map(|i| {
            let runtime = runtime.clone();
            let barrier = barrier.clone();
            let handle = rt.handle().clone();
            std::thread::spawn(move || {
                let _entered = handle.enter();
                barrier.wait();
                advancement::recompute_job(&runtime, &format!("job-{i}"))
            })
        })
        .collect();
    threads
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect()
}

/// However many callers arrive, one sweep of the execution runs and one waits
/// at a time; every other caller joins the waiting one.
fn assert_one_running_and_one_waiting(runtime: &WorkflowRuntime) {
    let stats = runtime.sweeps.stats();
    assert!(
        stats.peak_running <= 1 && stats.peak_queued <= 1,
        "{stats:?}"
    );
    assert!(stats.joins > 0, "{stats:?}");
}

/// A fan-out's siblings all finish at once. Each recompute must land, most of
/// them by joining a sweep another caller runs rather than running their own,
/// the wave must cost a bounded number of write attempts, and every job must
/// end on its derived status.
#[test]
fn siblings_ending_turns_together_recompute_without_a_retry_storm() {
    const N: usize = 64;
    let rt = storage::race_runtime();
    let (runtime, host, _dir) = rt.block_on(fixture(false));
    let db = host.owning.clone();
    rt.block_on(seed_siblings(&db, N, 256, Shape::FanOut));

    let before = db.write_attempt_count();
    let results = recompute_siblings_at_once(&rt, &runtime, N);
    let attempts = db.write_attempt_count() - before;
    let sweeps = host.sweeps.load(Ordering::SeqCst);

    let failed: Vec<_> = results.iter().filter_map(|r| r.as_ref().err()).collect();
    assert!(failed.is_empty(), "every recompute must land: {failed:?}");
    assert!(
        sweeps <= N / 4,
        "{N} concurrent recomputes of one execution ran {sweeps} sweeps"
    );
    assert_one_running_and_one_waiting(&runtime);
    assert!(
        attempts <= 2 * N,
        "{N} concurrent recomputes of one execution made {attempts} write attempts"
    );
    assert_eq!(
        rt.block_on(count(
            &db,
            "SELECT COUNT(*) FROM jobs WHERE execution_id = 'exec' AND status = 'complete'"
        )),
        N as i64
    );
    assert_eq!(
        rt.block_on(text(&db, "SELECT status FROM executions WHERE id = 'exec'")),
        "complete"
    );
}

/// The warm sessions of a finished execution all reach EOF together. Nothing
/// needs writing, so no sweep may rewrite a row or retry, and most callers
/// join a sweep rather than run one.
#[test]
fn tearing_down_a_finished_execution_rewrites_nothing_and_never_retries() {
    const N: usize = 64;
    let rt = storage::race_runtime();
    let (runtime, host, _dir) = rt.block_on(fixture(false));
    let db = host.owning.clone();
    rt.block_on(seed_siblings(&db, N, 256, Shape::Teardown));
    let stamped = rt.block_on(stamps(&db));

    let before = db.write_attempt_count();
    let results = recompute_siblings_at_once(&rt, &runtime, N);
    let attempts = db.write_attempt_count() - before;
    let sweeps = host.sweeps.load(Ordering::SeqCst);

    let failed: Vec<_> = results.iter().filter_map(|r| r.as_ref().err()).collect();
    assert!(failed.is_empty(), "every recompute must land: {failed:?}");
    assert!(
        sweeps <= N / 4,
        "{N} concurrent recomputes of one execution ran {sweeps} sweeps"
    );
    assert_one_running_and_one_waiting(&runtime);
    assert_eq!(
        attempts, sweeps,
        "a sweep with nothing to write must commit on its first attempt"
    );
    assert_eq!(
        rt.block_on(stamps(&db)),
        stamped,
        "a sweep with nothing to change must not rewrite any job or the execution"
    );
}

/// The per-job facts are read through statements prepared once per sweep, so
/// what a sweep prepares does not grow with the number of jobs.
#[tokio::test]
async fn one_sweep_prepares_the_same_statements_whatever_the_execution_size() {
    let mut prepared = Vec::new();
    for n in [8, 64] {
        let (_runtime, host, _dir) = fixture(false).await;
        seed_siblings(&host.owning, n, 0, Shape::Teardown).await;
        let before = host.owning.read_statement_count();
        sweep_once(&host.owning).await;
        prepared.push(host.owning.read_statement_count() - before);
    }
    assert_eq!(
        prepared[0], prepared[1],
        "statements prepared by one sweep of 8 jobs and of 64 jobs"
    );
}

/// `recompute_execution_jobs` on the calling thread, as a turn end calls it.
async fn recompute_execution(runtime: &WorkflowRuntime) -> Result<(), String> {
    let runtime = runtime.clone();
    tokio::task::spawn_blocking(move || advancement::recompute_execution_jobs(&runtime, EXEC))
        .await
        .unwrap()
}

/// A recompute whose sweep changes nothing writes nothing, so it cannot
/// conflict with a transaction that has written the execution row and is
/// still open, and the execution keeps the completion stamp it was given on
/// finishing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sweep_with_nothing_to_change_leaves_an_open_execution_write_alone() {
    let (runtime, host, _dir) = fixture(false).await;
    let db = host.owning.clone();
    seed_siblings(&db, 4, 0, Shape::Teardown).await;

    let (began_tx, began_rx) = tokio::sync::oneshot::channel();
    let began = Arc::new(Mutex::new(Some(began_tx)));
    let release = Arc::new(tokio::sync::Notify::new());
    let holder = tokio::spawn({
        let db = db.clone();
        let release = release.clone();
        async move {
            db.write(move |conn| {
                let began = began.clone();
                let release = release.clone();
                Box::pin(async move {
                    conn.execute("UPDATE executions SET seq = seq WHERE id = 'exec'", ())
                        .await?;
                    let began = began.lock().unwrap().take();
                    if let Some(began) = began {
                        let _ = began.send(());
                    }
                    let _ =
                        tokio::time::timeout(Duration::from_millis(750), release.notified()).await;
                    Ok(())
                })
            })
            .await
        }
    });
    began_rx.await.unwrap();

    let before = db.write_attempt_count();
    recompute_execution(&runtime).await.unwrap();
    let attempts = db.write_attempt_count() - before;
    let holder_still_open = !holder.is_finished();
    release.notify_one();
    holder.await.unwrap().unwrap();

    assert_eq!(
        attempts, 1,
        "the sweep must not retry against the open write"
    );
    assert!(
        holder_still_open,
        "the sweep must not wait for the open write to commit"
    );
    assert_eq!(
        text(
            &db,
            "SELECT status || ':' || completed_at FROM executions WHERE id = 'exec'"
        )
        .await,
        "complete:1"
    );
}

/// A blocked condition verdict and the sweep that completes the execution's
/// last job commit concurrently, on an execution with no issue to share a
/// write. Each reads the other's input as it was: the verdict's transaction
/// sees the job still running, the sweep sees no blocked verdict. Their
/// execution writes are what make one of them retry against the other's
/// facts; without them both commit and the execution reads `complete` while a
/// condition is still blocked, which nothing later repairs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocked_verdict_racing_the_last_jobs_sweep_keeps_the_execution_running() {
    let (runtime, host, _dir) = fixture(false).await;
    let db = host.owning.clone();
    let snapshot = serde_json::json!({"recipe": {"id":"recipe", "name":"Recipe", "description":null, "trigger":"manual",
        "nodes":[node("agent-0", "agent"), node("cond", "condition")], "edges":[]},
        "agents":{}, "skills":{}, "triggerContext":{"projectId":"p","triggerType":"manual"},
        "delegatedPackets":[], "createdAt":1});
    db.execute_script("INSERT OR IGNORE INTO workspaces(id,name,created_at,updated_at) VALUES('workspace','Workspace',1,1);
        INSERT OR IGNORE INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','workspace','P','proj','/tmp/workflow',1,1);").await.unwrap();
    db.execute(
        "INSERT INTO executions(id,recipe_id,project_id,status,started_at,seq,snapshot) VALUES('exec','recipe','p','running',1,1,?1)",
        (snapshot.to_string(),),
    )
    .await
    .unwrap();
    db.execute_script(
        "INSERT INTO jobs(id,execution_id,recipe_node_id,project_id,status,node_name,uri_segment,started_at,created_at,updated_at)
           VALUES('job-0','exec','agent-0','p','running','agent-0','agent-0',1,1,1);
         INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('run-0','job-0','exited',2,3);
         INSERT INTO turns(id,session_id,job_id,run_id,sequence,state,start_reason,created_at,ended_at,updated_at)
           VALUES('turn-0','session-0','job-0','run-0',1,'complete','initial',2,3,3);
         UPDATE jobs SET current_turn_id='turn-0' WHERE id='job-0';",
    )
    .await
    .unwrap();

    let (began_tx, began_rx) = tokio::sync::oneshot::channel();
    let began = Arc::new(Mutex::new(Some(began_tx)));
    let release = Arc::new(tokio::sync::Notify::new());
    let verdict = tokio::spawn({
        let db = db.clone();
        let release = release.clone();
        async move {
            db.write(move |conn| {
                let began = began.clone();
                let release = release.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO condition_evaluations(id, execution_id, recipe_node_id, outcome, result_port, error_message, evaluated_at)
                         VALUES('blocked', 'exec', 'cond', 'blocked', '', 'no port fits', 1)",
                        (),
                    )
                    .await?;
                    crate::transitions::outcome::recompute_execution_status_conn(conn, EXEC)
                        .await?;
                    let began = began.lock().unwrap().take();
                    if let Some(began) = began {
                        let _ = began.send(());
                        let _ = tokio::time::timeout(
                            Duration::from_secs(2),
                            release.notified(),
                        )
                        .await;
                    }
                    Ok(())
                })
            })
            .await
        }
    });
    began_rx.await.unwrap();
    let sweep = tokio::spawn({
        let runtime = runtime.clone();
        async move { recompute_execution(&runtime).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    release.notify_one();
    verdict.await.unwrap().unwrap();
    sweep.await.unwrap().unwrap();

    assert_eq!(
        text(&db, "SELECT status FROM jobs WHERE id = 'job-0'").await,
        "complete"
    );
    assert_eq!(
        text(&db, "SELECT status FROM executions WHERE id = 'exec'").await,
        "running",
        "a still-blocked condition keeps its execution running"
    );
}

/// A turn end's sweep fails and is its execution's last event, so the job it
/// should have settled stays `running` and the execution is owed. A repair
/// attempt that fails keeps the debt; the next one projects the job and
/// clears it.
#[test]
fn a_failed_last_event_sweep_is_repaired_by_a_later_attempt() {
    let rt = storage::race_runtime();
    let (runtime, host, _dir) = rt.block_on(fixture(false));
    let db = host.owning.clone();
    rt.block_on(seed_siblings(&db, 4, 0, Shape::FanOut));
    // The turn end's turn at the gate ended without a commit.
    rt.block_on(async {
        drop(
            runtime
                .sweeps
                .enter(db.path(), EXEC, advancement::Admission::Coalesce)
                .await,
        )
    });
    assert_eq!(runtime.sweeps.owed_executions(), [EXEC]);
    let running = "SELECT COUNT(*) FROM jobs WHERE execution_id = 'exec' AND status = 'running'";

    host.fail_database.store(1, Ordering::SeqCst);
    advancement::recompute::repair_owed_sweeps(&runtime);
    assert_eq!(
        runtime.sweeps.owed_executions(),
        [EXEC],
        "a failed repair keeps the debt"
    );
    assert_eq!(rt.block_on(count(&db, running)), 4);

    advancement::recompute::repair_owed_sweeps(&runtime);
    assert!(runtime.sweeps.owed_executions().is_empty());
    assert_eq!(rt.block_on(count(&db, running)), 0);
}

/// A snapshot that is absent is the snapshot's fault, not the read's: the
/// sweep leaves the execution as it is and commits. Only that kind of error
/// is absorbed; a failed read fails the sweep instead.
#[tokio::test]
async fn an_execution_without_a_snapshot_is_skipped_not_failed() {
    let (_runtime, host, _dir) = fixture(false).await;
    let db = host.owning.clone();
    seed_siblings(&db, 2, 0, Shape::FanOut).await;
    db.execute(
        "UPDATE executions SET snapshot = NULL WHERE id = 'exec'",
        (),
    )
    .await
    .unwrap();
    let missing = db
        .read(|conn| {
            Box::pin(async move { advancement::load_execution_snapshot_conn(conn, EXEC).await })
        })
        .await
        .unwrap_err();
    assert!(matches!(missing, storage::DbError::Row(_)), "{missing:?}");
    let outcome = sweep_once(&db).await;
    assert!(outcome.changes.is_empty());
}

fn cpu_seconds() -> f64 {
    // SAFETY: getrusage fills a zeroed rusage for RUSAGE_SELF.
    let usage = unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut usage);
        usage
    };
    let seconds = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    seconds(usage.ru_utime) + seconds(usage.ru_stime)
}

/// The 2026-12-11 incident's shape: 154 siblings over a 24 MB snapshot, both
/// as a fan-out and as a teardown. Prints one row per shape. The test binary
/// does not install the counting allocator, so the CPU seconds exclude its
/// contention.
///
/// `cargo test -p cairn-workflow --lib bench_sibling_recompute_storm -- --ignored --nocapture`
#[test]
#[ignore = "bench: run by hand with --ignored --nocapture"]
fn bench_sibling_recompute_storm() {
    const N: usize = 154;
    const SNAPSHOT_BYTES: usize = 24_000_000;
    println!(
        "| shape | wall s | sweeps run | attempts/recompute | failed | retry-exhausted | cpu s | solo sweep ms | statements/sweep |"
    );
    println!("|---|---|---|---|---|---|---|---|---|");
    for shape in [Shape::FanOut, Shape::Teardown] {
        let rt = storage::race_runtime();
        let (runtime, host, _dir) = rt.block_on(fixture(false));
        let db = host.owning.clone();
        rt.block_on(seed_siblings(&db, N, SNAPSHOT_BYTES / N, shape));

        let before = db.write_attempt_count();
        let cpu_before = cpu_seconds();
        let started = Instant::now();
        let results = recompute_siblings_at_once(&rt, &runtime, N);
        let wall = started.elapsed();
        let cpu = cpu_seconds() - cpu_before;
        let attempts = db.write_attempt_count() - before;
        let sweeps = host.sweeps.load(Ordering::SeqCst);
        let failed = results.iter().filter(|r| r.is_err()).count();
        let exhausted = results
            .iter()
            .filter(|r| r.as_ref().is_err_and(|e| e.contains("attempts over")))
            .count();

        if let Some(Err(error)) = results.iter().find(|r| r.is_err()) {
            println!("{shape:?}: first failure: {error}");
        }
        println!("{shape:?}: gate {:?}", runtime.sweeps.stats());

        let statements_before = db.read_statement_count();
        let solo = Instant::now();
        rt.block_on(sweep_once(&db));
        let solo = solo.elapsed();
        let statements = db.read_statement_count() - statements_before;

        println!(
            "| {shape:?} | {:.2} | {sweeps} | {:.2} | {failed} | {exhausted} | {cpu:.2} | {:.0} | {statements} |",
            wall.as_secs_f64(),
            attempts as f64 / N as f64,
            solo.as_secs_f64() * 1e3,
        );
    }
}
