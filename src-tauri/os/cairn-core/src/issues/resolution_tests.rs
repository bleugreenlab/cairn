#![cfg_attr(not(test), allow(dead_code))]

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
pub enum OnTerm {
    Exit,
    Ignore,
}

pub struct FanOut {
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

pub fn register(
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

pub const BASE_SQL: &str = "
    INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
    INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
     VALUES('p-1', 'w', 'Proj', 'proj', '/tmp/proj', 1, 1);
    INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
     VALUES('issue-1', 'p-1', 1, 'Issue', 'active', 'idle', 'none', 1, 1);";

pub fn job_sql(job: &str, parent: Option<&str>, status: &str, created_at: i64) -> String {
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

pub async fn orchestrator_over(name: &str, sql: &str) -> Orchestrator {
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

pub async fn finished_fan_out(prefix: &str, tasks: usize, on_term: OnTerm) -> FanOut {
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
    pub fn new(orch: Orchestrator, runs: Vec<String>, pids: Vec<u32>) -> Self {
        Self { orch, runs, pids }
    }

    pub fn registered(&self) -> usize {
        self.runs
            .iter()
            .filter(|run| self.orch.process_state.has_process(run) == Some(true))
            .count()
    }
}

pub async fn settled_event(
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
                event.kind == cairn_fleet::runner_events::RunnerEventKind::IssueResolutionSettled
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

pub async fn wait_for_issue_status(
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
