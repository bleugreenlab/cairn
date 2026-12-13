//! An issue whose reporter fanned out to many delegated tasks, every one of
//! them finished but still holding an open session, a live run and a warm
//! provider process: the shape cairn/9026 resolved with. The processes are
//! real children (`sleep`), because a resolution signals and waits on them; a
//! mock pid would have it signal an unrelated process.

use crate::agent_process::process::RunHandle;
use crate::db::DbState;
use crate::orchestrator::{Orchestrator, OrchestratorBuilder};
use crate::services::testing::TestServicesBuilder;
use crate::services::ChildProcess;
use crate::storage::SearchIndex;
use std::io::{BufRead, Write};
use std::process::{Child, ExitStatus};
use std::sync::{Arc, Mutex};

/// A real child process, signalled and reaped by pid as a provider's is.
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
    /// The whole group, as a provider's child is killed, so a shell's
    /// `sleep` does not outlive it.
    fn kill(&mut self) -> std::io::Result<()> {
        nix::sys::signal::killpg(
            nix::unistd::Pid::from_raw(self.0.id() as i32),
            nix::sys::signal::Signal::SIGKILL,
        )
        .map_err(std::io::Error::from)
    }
}

/// How the fixture's children answer SIGTERM.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum OnTerm {
    Exit,
    /// The child ignores SIGTERM, so each end waits out its whole grace
    /// before the SIGKILL.
    Ignore,
}

/// The fixture's processes, killed by pid when it drops so that a failed test
/// leaves no `sleep` behind.
pub(crate) struct FanOut {
    pub orch: Orchestrator,
    /// The reporter's run first, then each task's.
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

/// Register `run`'s process on `orch`: warm and idle, or busy in `turn`.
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

/// The base rows: one project with one active issue, `issue-1`.
pub(crate) const BASE_SQL: &str = "
    INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
    INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
     VALUES('p-1', 'w', 'Proj', 'proj', '/tmp/proj', 1, 1);
    INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
     VALUES('issue-1', 'p-1', 1, 'Issue', 'active', 'idle', 'none', 1, 1);";

/// The rows of one job with an open session and a live run on it.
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
    let db = crate::storage::migrated_test_db(name).await;
    db.execute_script(sql).await.unwrap();
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(db), search)),
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        crate::resource_support::testing::port(),
    )
    .build()
}

/// A complete reporter on `issue-1` with `tasks` complete delegated tasks
/// beneath it, each holding an open session, a live run and a warm process.
/// Run ids carry `prefix`, so tests running at once never share one.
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
    /// A fixture over processes the caller registered itself.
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

/// The `issue_resolution_settled` detail recorded for `issue_id`, waiting at
/// most `within` for the settlement to finish: from the runner-event sink's
/// buffer while it has no journal, else from the journal's rows once flushed.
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

/// Poll until `issue-1` reads `status`, at most `within`.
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

/// The time a resolution of 150 finished tasks takes to its row and to the
/// end of its settlement, on an idle test database. Run explicitly:
/// `bench_resolution_of_150_finished_jobs -- --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement, not a check"]
async fn bench_resolution_of_150_finished_jobs() {
    for (label, on_term, tasks) in [
        ("exits on SIGTERM", OnTerm::Exit, 15),
        ("exits on SIGTERM", OnTerm::Exit, 150),
        ("ignores SIGTERM", OnTerm::Ignore, 150),
    ] {
        let prefix = match on_term {
            OnTerm::Exit => format!("bench-exit-{tasks}"),
            OnTerm::Ignore => format!("bench-ignore-{tasks}"),
        };
        let jobs = tasks + 1;
        let fan_out = finished_fan_out(&prefix, tasks, on_term).await;
        let orch = fan_out.orch.clone();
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
        println!(
            "bench_resolution_of_150_finished_jobs [{label}]: {jobs} jobs; row after {:.3} s; settled after {:.3} s ({:.1} ms per job); processes left {}",
            to_row.as_secs_f64(),
            to_settled.as_secs_f64(),
            to_settled.as_secs_f64() * 1000.0 / jobs as f64,
            fan_out.registered(),
        );
    }
}
