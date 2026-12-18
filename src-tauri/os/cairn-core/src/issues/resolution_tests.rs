use crate::agent_process::process::RunHandle;
use crate::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::services::ChildProcess;
use cairn_core_base::storage::SearchIndex;
use std::io::{BufRead, Write};
use std::process::{Child, ExitStatus};
use std::sync::{Arc, Mutex};

struct Spawned(Child);

impl ChildProcess for Spawned {
    fn id(&self) -> u32 {
        self.0.id()
    }
    fn take_stdout(&mut self) -> Option<Box<dyn BufRead + Send>> {
        None
    }
    fn take_stderr(&mut self) -> Option<Box<dyn BufRead + Send>> {
        None
    }
    fn take_stdin(&mut self) -> Option<Box<dyn Write + Send>> {
        None
    }
    fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
        self.0.try_wait()
    }
    // WHY: Signal the whole group so a shell's sleep child cannot outlive it.
    fn kill(&mut self) -> std::io::Result<()> {
        nix::sys::signal::killpg(
            nix::unistd::Pid::from_raw(self.0.id() as i32),
            nix::sys::signal::Signal::SIGKILL,
        )
        .map_err(std::io::Error::from)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum OnTerm {
    Exit,
    Ignore,
}

pub(crate) struct FanOut {
    pub orch: Orchestrator,
    pub runs: Vec<String>,
    pids: Vec<u32>,
}

impl Drop for FanOut {
    fn drop(&mut self) {
        for pid in &self.pids {
            let _ = nix::sys::signal::killpg(
                nix::unistd::Pid::from_raw(*pid as i32),
                nix::sys::signal::Signal::SIGKILL,
            );
        }
    }
}

fn spawn_child(on_term: OnTerm) -> Child {
    let mut command = match on_term {
        OnTerm::Exit => {
            let mut command = std::process::Command::new("sleep");
            command.arg("600");
            command
        }
        OnTerm::Ignore => {
            let mut command = std::process::Command::new("sh");
            command.args(["-c", "trap '' TERM; sleep 600"]);
            command
        }
    };
    use std::os::unix::process::CommandExt;
    command
        .process_group(0)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("spawn a fixture child")
}

pub(crate) fn register(
    orch: &Orchestrator,
    run: &str,
    session: &str,
    job: &str,
    busy_turn: Option<&str>,
    on_term: OnTerm,
) -> u32 {
    let child = spawn_child(on_term);
    let pid = child.id();
    let child: Arc<Mutex<Option<Box<dyn ChildProcess>>>> =
        Arc::new(Mutex::new(Some(Box::new(Spawned(child)))));
    let handle = RunHandle::new(
        child,
        Arc::new(Mutex::new(None)),
        Some(session.to_string()),
        Some(job.to_string()),
    );
    orch.process_state
        .register_process(run.to_string(), handle)
        .expect("register the fixture process");
    match busy_turn {
        Some(turn) => {
            orch.process_state.begin_turn(run, turn);
        }
        None => {
            orch.process_state.transition_to_warm(run);
        }
    }
    pid
}

pub(crate) const BASE_SQL: &str = "
    INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
    INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
     VALUES('p-1', 'w', 'Proj', 'proj', '/tmp/proj', 1, 1);
    INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
     VALUES('issue-1', 'p-1', 1, 'Issue', 'active', 'idle', 'none', 1, 1);";

pub(crate) fn job_sql(job: &str, parent: Option<&str>, status: &str, created_at: i64) -> String {
    let (issue, parent) = match parent {
        Some(parent) => ("NULL".to_string(), format!("'{parent}'")),
        None => ("'issue-1'".to_string(), "NULL".to_string()),
    };
    format!(
        "INSERT INTO jobs(id, project_id, issue_id, parent_job_id, node_name, status, created_at, updated_at)
          VALUES('{job}', 'p-1', {issue}, {parent}, '{job}', '{status}', {created_at}, {created_at});
         INSERT INTO sessions(id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
          VALUES('s-{job}', '{job}', 'claude', 'native-{job}', 'open', 1, {created_at}, {created_at});
         INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
          VALUES('r-{job}', 'p-1', '{job}', 'live', 's-{job}', {created_at}, {created_at});"
    )
}

pub(crate) async fn orchestrator_over(name: &str, sql: &str) -> Orchestrator {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    db.execute_script(sql).await.unwrap();
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(db), search)),
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        crate::surface_testing::surface_ports(),
    )
    .build()
}

pub(crate) async fn finished_fan_out(prefix: &str, tasks: usize, on_term: OnTerm) -> FanOut {
    let reporter = format!("{prefix}-reporter");
    let mut sql = format!("{BASE_SQL}\n{}", job_sql(&reporter, None, "complete", 1));
    let tasks: Vec<String> = (0..tasks)
        .map(|i| format!("{prefix}-task-{i:03}"))
        .collect();
    for (i, task) in tasks.iter().enumerate() {
        sql.push_str(&job_sql(task, Some(&reporter), "complete", 2 + i as i64));
    }
    let orch = orchestrator_over(&format!("{prefix}.db"), &sql).await;
    let mut runs = Vec::new();
    let mut pids = Vec::new();
    for job in std::iter::once(&reporter).chain(tasks.iter()) {
        let run = format!("r-{job}");
        pids.push(register(
            &orch,
            &run,
            &format!("s-{job}"),
            job,
            None,
            on_term,
        ));
        runs.push(run);
    }
    FanOut { orch, runs, pids }
}

impl FanOut {
    pub(crate) fn new(orch: Orchestrator, runs: Vec<String>, pids: Vec<u32>) -> Self {
        Self { orch, runs, pids }
    }

    pub(crate) fn registered(&self) -> usize {
        self.runs
            .iter()
            .filter(|run| self.orch.process_state.has_process(run) == Some(true))
            .count()
    }
}

pub(crate) async fn settled_event(
    orch: &Orchestrator,
    issue_id: &str,
    within: std::time::Duration,
) -> Option<serde_json::Value> {
    let deadline = std::time::Instant::now() + within;
    loop {
        let events = orch.fleet.runner_events();
        let mut found = events
            .recent()
            .into_iter()
            .rev()
            .find(|event| {
                event.kind == crate::fleet::runner_events::RunnerEventKind::IssueResolutionSettled
                    && event.detail["issue_id"] == issue_id
            })
            .map(|event| event.detail);
        if found.is_none() && events.journal_state().attached {
            events.flush(std::time::Duration::from_secs(5));
            found = orch
                .db
                .local
                .query_opt_text(
                    "SELECT detail_json FROM runner_events
                      WHERE kind = 'issue_resolution_settled'
                        AND json_extract(detail_json, '$.issue_id') = ?1
                      ORDER BY occurred_at_ms DESC LIMIT 1",
                    (issue_id.to_string(),),
                )
                .await
                .unwrap()
                .map(|detail| serde_json::from_str(&detail).unwrap());
        }
        if found.is_some() || std::time::Instant::now() >= deadline {
            return found;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

pub(crate) async fn settled_events(orch: &Orchestrator, issue_id: &str) -> usize {
    let events = orch.fleet.runner_events();
    if events.journal_state().attached {
        events.flush(std::time::Duration::from_secs(5));
        return orch
            .db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM runner_events
                  WHERE kind = 'issue_resolution_settled'
                    AND json_extract(detail_json, '$.issue_id') = ?1",
                (issue_id.to_string(),),
            )
            .await
            .unwrap()
            .unwrap_or_default() as usize;
    }
    events
        .recent()
        .into_iter()
        .filter(|event| {
            event.kind == crate::fleet::runner_events::RunnerEventKind::IssueResolutionSettled
                && event.detail["issue_id"] == issue_id
        })
        .count()
}

pub(crate) async fn owed_marks(orch: &Orchestrator) -> Option<(bool, bool, bool)> {
    crate::execution::resolution_cleanups::issue_entry(&orch.db.local, "issue-1")
        .await
        .unwrap()
        .map(|entry| {
            (
                entry.resources_settled_at_ms.is_some(),
                entry.tail_settled_at_ms.is_some(),
                entry.teardown_settled_at_ms.is_some(),
            )
        })
}

pub(crate) async fn wait_for_issue_status(
    orch: &Orchestrator,
    status: &str,
    within: std::time::Duration,
) -> bool {
    let deadline = std::time::Instant::now() + within;
    loop {
        let current = orch
            .db
            .local
            .query_opt_text("SELECT status FROM issues WHERE id = 'issue-1'", ())
            .await
            .unwrap();
        if current.as_deref() == Some(status) {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

async fn settled_issue(name: &str) -> Orchestrator {
    let sql = format!(
        "{BASE_SQL}\n{}\nUPDATE runs SET status = 'exited' WHERE id = 'r-{name}-job';",
        job_sql(&format!("{name}-job"), None, "complete", 1)
    );
    orchestrator_over(&format!("{name}.db"), &sql).await
}

async fn wait_for_marks(orch: &Orchestrator, marks: Option<(bool, bool, bool)>) -> bool {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while std::time::Instant::now() < deadline {
        if owed_marks(orch).await == marks {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    false
}

fn resolution_db_changes(emitter: &cairn_core_base::services::testing::CapturingEmitter) -> usize {
    emitter
        .events_named("db-change")
        .iter()
        .filter(|change| change.to_string().contains("issues"))
        .count()
}

struct SharedEmitter(Arc<cairn_core_base::services::testing::CapturingEmitter>);

impl cairn_core_base::services::EventEmitter for SharedEmitter {
    fn emit(&self, event: &str, payload: serde_json::Value) -> Result<(), String> {
        self.0.emit(event, payload)
    }
    fn emit_empty(&self, event: &str) -> Result<(), String> {
        self.0.emit_empty(event)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeat_resolution_of_a_settled_issue_runs_no_cascade() {
    let db = cairn_core_base::storage::migrated_test_db("repeat-settled.db").await;
    db.execute_script(format!(
        "{BASE_SQL}\n{}\nUPDATE runs SET status = 'exited' WHERE id = 'r-repeat-job';",
        job_sql("repeat-job", None, "complete", 1)
    ))
    .await
    .unwrap();
    let emitter = Arc::new(cairn_core_base::services::testing::CapturingEmitter::new());
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(db), search)),
        Arc::new(
            TestServicesBuilder::new()
                .with_emitter(SharedEmitter(emitter.clone()))
                .build(),
        ),
        tempfile::tempdir().unwrap().keep(),
        crate::surface_testing::surface_ports(),
    )
    .build();

    crate::issues::status::update_status(
        &orch,
        "issue-1",
        "done",
        crate::issues::status::ResolutionActor::User,
    )
    .await
    .unwrap();
    assert!(
        wait_for_marks(&orch, None).await,
        "the tail, the spawned teardown and the resources settle, and the entry clears"
    );
    assert_eq!(settled_events(&orch, "issue-1").await, 1);
    let changes = resolution_db_changes(&emitter);

    let repeat = crate::issues::status::update_status(
        &orch,
        "issue-1",
        "done",
        crate::issues::status::ResolutionActor::User,
    )
    .await
    .unwrap();
    assert_eq!(
        repeat,
        crate::issues::status::StatusUpdate::default(),
        "a repeat hands no branches to a teardown"
    );
    let db = orch.db.local.clone();
    let report = crate::issues::status::resolve_terminal(
        &orch,
        &db,
        "issue-1",
        crate::transitions::Resolution::Done,
        crate::issues::status::StopFailure::Refuses,
    )
    .await
    .unwrap();
    assert!(report.repeat && report.resources.is_empty(), "{report}");

    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert_eq!(settled_events(&orch, "issue-1").await, 1);
    assert_eq!(resolution_db_changes(&emitter), changes);
    assert_eq!(owed_marks(&orch).await, None, "a repeat enrols nothing");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeat_resolution_with_owed_cleanup_settles_only_that() {
    let fan_out = finished_fan_out("repeat-owed", 1, OnTerm::Exit).await;
    let orch = fan_out.orch.clone();
    let gate = crate::orchestrator::lifecycle::resolution_kill_gate::hold(fan_out.runs.clone());
    gate.fail("process exit not confirmed");
    let db = orch.db.local.clone();
    let first = crate::issues::status::resolve_terminal(
        &orch,
        &db,
        "issue-1",
        crate::transitions::Resolution::Done,
        crate::issues::status::StopFailure::Refuses,
    )
    .await
    .unwrap();
    assert!(first.has_pending(), "{first}");
    assert_eq!(owed_marks(&orch).await, Some((false, true, false)));
    assert_eq!(fan_out.registered(), 2);
    let stuck = crate::issues::status::resolve_terminal(
        &orch,
        &db,
        "issue-1",
        crate::transitions::Resolution::Done,
        crate::issues::status::StopFailure::Refuses,
    )
    .await
    .unwrap();
    assert!(stuck.repeat && stuck.has_pending(), "{stuck}");
    drop(gate);

    let retry = crate::orchestrator::lifecycle::resolution_kill_gate::hold(fan_out.runs.clone());
    retry.release();
    let repeat = crate::issues::status::resolve_terminal(
        &orch,
        &db,
        "issue-1",
        crate::transitions::Resolution::Done,
        crate::issues::status::StopFailure::Refuses,
    )
    .await
    .unwrap();
    assert!(repeat.repeat, "{repeat}");
    assert_eq!(
        fan_out.registered(),
        0,
        "the repeat ended the owed processes"
    );
    assert_eq!(
        settled_events(&orch, "issue-1").await,
        1,
        "the repeat records no settlement of its own"
    );
    crate::execution::teardown::reconcile_resolved_resources(&orch).await;
    assert_eq!(owed_marks(&orch).await, Some((true, true, false)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tail_cut_short_by_a_restart_is_finished_by_the_reconcile_pass() {
    let orch = settled_issue("tail-cut").await;
    let residence = crate::scratch::ensure_job_scratch_dir("tail-cut-job", None);
    crate::issues::status::tail_cut::arm("issue-1");
    let db = orch.db.local.clone();
    crate::issues::status::resolve_terminal(
        &orch,
        &db,
        "issue-1",
        crate::transitions::Resolution::Closed,
        crate::issues::status::StopFailure::Refuses,
    )
    .await
    .unwrap();
    assert_eq!(
        owed_marks(&orch).await,
        Some((false, false, false)),
        "the row enrolled the issue as owing everything"
    );
    assert_eq!(
        db.query_opt_text(
            "SELECT status FROM sessions WHERE id = 's-tail-cut-job'",
            ()
        )
        .await
        .unwrap()
        .as_deref(),
        Some("closed")
    );

    let rebooted = OrchestratorBuilder::new(
        orch.db.clone(),
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        crate::surface_testing::surface_ports(),
    )
    .build();
    drop(orch);
    crate::execution::teardown::reconcile_resolved_resources(&rebooted).await;
    assert_eq!(
        owed_marks(&rebooted).await,
        None,
        "tail, resources and teardown settled"
    );
    assert!(
        !residence.exists(),
        "the teardown ran: {}",
        residence.display()
    );
    assert_eq!(
        settled_events(&rebooted, "issue-1").await,
        0,
        "finishing an owed tail records no settlement"
    );
    let ((), second) = rebooted
        .db
        .local
        .own_reads(crate::execution::teardown::reconcile_resolved_resources(
            &rebooted,
        ))
        .await;
    assert_eq!(second.statements, 1, "nothing is left for the next pass");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tail_step_that_fails_leaves_the_tail_and_teardown_owed() {
    let orch = settled_issue("tail-fault").await;
    crate::issues::status::tail_cut::arm("issue-1");
    let db = orch.db.local.clone();
    crate::issues::status::resolve_terminal(
        &orch,
        &db,
        "issue-1",
        crate::transitions::Resolution::Closed,
        crate::issues::status::StopFailure::Refuses,
    )
    .await
    .unwrap();
    db.execute_batch("ALTER TABLE main_incidents RENAME TO main_incidents_away")
        .await
        .unwrap();
    crate::execution::teardown::reconcile_resolved_resources(&orch).await;
    let owed = crate::execution::resolution_cleanups::issue_entry(&db, "issue-1")
        .await
        .unwrap()
        .expect("the tail is still owed");
    assert_eq!(
        owed.tail_settled_at_ms, None,
        "a failed step leaves the tail owed"
    );
    assert_eq!(
        owed.teardown_settled_at_ms, None,
        "no teardown runs before the tail is settled"
    );
    db.execute_batch("ALTER TABLE main_incidents_away RENAME TO main_incidents")
        .await
        .unwrap();
    crate::execution::teardown::reconcile_resolved_resources_at(
        &orch,
        chrono::Utc::now().timestamp_millis() + crate::execution::resolution_cleanups::RETRY_CAP_MS,
    )
    .await;
    assert_eq!(
        owed_marks(&orch).await,
        None,
        "with the fault gone, the next pass settles the tail and everything after it"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compile_hold_recheck_that_cannot_read_its_holds_says_so() {
    let orch = settled_issue("recheck-fault").await;
    assert!(
        crate::execution::checks_base_compile::recheck_compile_holds(&orch, None, None)
            .await
            .is_ok()
    );
    orch.db
        .local
        .execute_batch("ALTER TABLE check_compile_holds RENAME TO check_compile_holds_away")
        .await
        .unwrap();
    assert!(
        crate::execution::checks_base_compile::recheck_compile_holds(&orch, None, None)
            .await
            .is_err(),
        "an unreadable hold census is not a completed recheck"
    );
}

const REPORT_INTENT_SQL: &str = "
    INSERT INTO executions(id, recipe_id, project_id, issue_id, status, lifecycle, seq, started_at,
                           report_resolution_artifact_id, report_resolution_via, report_resolution_at)
     VALUES('exec-report', 'r', 'p-1', 'issue-1', 'complete', 'canonical', 1, 1,
            'artifact-report', 'confirmation', 100);";

async fn intent(orch: &Orchestrator) -> Option<String> {
    orch.db
        .local
        .query_opt_text(
            "SELECT report_resolution_artifact_id FROM executions WHERE id = 'exec-report'",
            (),
        )
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drains_queued_during_a_resolution_do_not_resettle_it() {
    let job = "drain-queue";
    let sql = format!(
        "{BASE_SQL}\n{}\n
         INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, started_at, updated_at)
          VALUES('t-{job}', 's-{job}', 'r-{job}', '{job}', 1, 'running', 'initial', 1, 1, 1);
         UPDATE jobs SET current_turn_id = 't-{job}', current_session_id = 's-{job}' WHERE id = '{job}';
         {REPORT_INTENT_SQL}",
        job_sql(job, None, "running", 1),
    );
    let orch = orchestrator_over(&format!("{job}.db"), &sql).await;
    let run = format!("r-{job}");
    let pid = register(
        &orch,
        &run,
        &format!("s-{job}"),
        job,
        Some(&format!("t-{job}")),
        OnTerm::Exit,
    );
    let fan_out = FanOut::new(orch.clone(), vec![run], vec![pid]);
    let gate = crate::orchestrator::lifecycle::resolution_kill_gate::hold(fan_out.runs.clone());
    let drainer = orch.clone();
    let first = cairn_common::task::spawn(async move {
        crate::execution::report_resolution::drain(&drainer, "exec-report").await
    });
    assert!(gate.wait_reached(1, std::time::Duration::from_secs(30)));
    for _ in 0..10 {
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            crate::execution::report_resolution::drain(&orch, "exec-report"),
        )
        .await
        .expect("a drain never waits on a held resolution")
        .unwrap();
    }
    gate.release();
    first.await.unwrap().unwrap();
    assert!(wait_for_issue_status(&orch, "done", std::time::Duration::from_secs(5)).await);
    assert_eq!(settled_events(&orch, "issue-1").await, 1);
    assert_eq!(
        intent(&orch).await,
        None,
        "the resolution consumed the intent"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drain_that_yields_resolves_on_a_later_pass() {
    let orch = settled_issue("drain-yields").await;
    orch.db
        .local
        .execute_script(REPORT_INTENT_SQL)
        .await
        .unwrap();
    let db = orch.db.local.clone();
    let held = crate::issues::crud::lock_resolution(&db, "issue-1").await;
    crate::execution::report_resolution::drain(&orch, "exec-report")
        .await
        .unwrap();
    assert_eq!(intent(&orch).await.as_deref(), Some("artifact-report"));
    assert!(!wait_for_issue_status(&orch, "done", std::time::Duration::ZERO).await);
    drop(held);

    crate::execution::report_resolution::drain_all(&orch).await;
    assert!(wait_for_issue_status(&orch, "done", std::time::Duration::from_secs(5)).await);
    let settled = settled_event(&orch, "issue-1", std::time::Duration::from_secs(5))
        .await
        .expect("the resolution records its settlement");
    assert_eq!(settled["requested_at_ms"], 100_000);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement, not a check"]
async fn bench_resolution_of_150_finished_jobs() {
    for (label, on_term, tasks, batches) in [
        ("exits on SIGTERM", OnTerm::Exit, 15, 0),
        ("exits on SIGTERM", OnTerm::Exit, 150, 0),
        ("exits on SIGTERM", OnTerm::Exit, 150, 20),
        ("ignores SIGTERM", OnTerm::Ignore, 150, 0),
    ] {
        let prefix = match on_term {
            OnTerm::Exit => format!("bench-exit-{tasks}-{batches}"),
            OnTerm::Ignore => format!("bench-ignore-{tasks}-{batches}"),
        };
        let jobs = tasks + 1;
        let fan_out = finished_fan_out(&prefix, tasks, on_term).await;
        let orch = fan_out.orch.clone();
        for batch in 0..batches {
            orch.db
                .local
                .execute_script(format!(
                    "INSERT INTO jobs(id, project_id, node_name, status, created_at, updated_at)
                      VALUES('{prefix}-other-{batch}', 'p-1', 'other', 'running', 1, 1);
                     INSERT INTO run_batch_detached(request_id, job_id, run_id, commits, holds_branch, state, reason, created_ms)
                      VALUES('{prefix}-batch-{batch}', '{prefix}-other-{batch}', 'run', 1, 1, 'running', 'detached', 1);"
                ))
                .await
                .unwrap();
        }
        let started = std::time::Instant::now();
        let resolver = orch.clone();
        let resolving = cairn_common::task::spawn(async move {
            let db = resolver.db.local.clone();
            crate::issues::status::resolve_terminal(
                &resolver,
                &db,
                "issue-1",
                crate::transitions::Resolution::Done,
                crate::issues::status::StopFailure::Refuses,
            )
            .await
            .map(|_| ())
            .map_err(|refusal| refusal.to_string())
        });
        assert!(
            wait_for_issue_status(&orch, "done", std::time::Duration::from_secs(1800)).await,
            "the resolution recorded its row"
        );
        let to_row = started.elapsed();
        resolving.await.unwrap().unwrap();
        let to_settled = started.elapsed();
        let resource_steps: Vec<String> =
            settled_event(&orch, "issue-1", std::time::Duration::from_secs(5))
                .await
                .map(|event| {
                    event["steps"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|step| {
                            step["step"]
                                .as_str()
                                .is_some_and(|step| step.starts_with("issue resources"))
                        })
                        .map(|step| format!("{} {} ms", step["step"], step["ms"]))
                        .collect()
                })
                .unwrap_or_default();
        println!(
            "bench_resolution_of_150_finished_jobs [{label}, {batches} running batches]: {jobs} jobs; row after {:.3} s; settled after {:.3} s ({:.1} ms per job); processes left {}; {}",
            to_row.as_secs_f64(),
            to_settled.as_secs_f64(),
            to_settled.as_secs_f64() * 1000.0 / jobs as f64,
            fan_out.registered(),
            resource_steps.join(", "),
        );
    }
}
