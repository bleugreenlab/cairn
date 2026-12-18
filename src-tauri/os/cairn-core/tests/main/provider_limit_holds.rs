//! Provider refusals are durable unfinished work, not successful turn endings.

use crate::common;
use cairn_core::credentials::{ClaudeAuth, CredentialStore};
use cairn_core::internal::agent_process::process::AgentProcessState;
use cairn_core::internal::backends::claude::{claude_runtime, dispatch_claude_result};
use cairn_core::internal::execution::advancement::recompute_job_status_conn;
use cairn_core::internal::execution::jobs::{continue_job_impl, promote_private_lanes_for_test};
use cairn_core::internal::orchestrator::lifecycle::{finalize_run, stop_job};
use cairn_core::internal::orchestrator::wakes::{
    load_active_provider_limit_holds, release_on_supply_change, resolve_provider_limit_hold,
    supersede_orphaned_provider_limit_holds, ProviderLimitHold, SUPPLY_RECHECK_SECS,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{JobStatus, RunStatus};
use cairn_core_base::db::DbState;
use cairn_core_base::identity::{CredentialStoreExt, UserIdentity};
use cairn_core_base::services::testing::{
    MockGitClient, RecordingProcessSpawner, TestServicesBuilder,
};
use cairn_core_base::services::{
    ChildProcess, CommandOutput, GitOutput, ProcessSpawner, SpawnConfig,
};
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_db::turso::params;
use cairn_models::subscription::testing::TempHomes;
use serde_json::json;
use std::io::{BufRead, BufReader, Read, Write};
use std::sync::{mpsc, Arc, Mutex, Weak};
use tempfile::TempDir;

const OBSERVED_AT: i64 = 1788545269;
const RESET_AT: i64 = 1788547200;
const LIMIT: &str = "You've hit your session limit · resets 2:40pm (America/New_York)";

// The stock recorder ends stdout immediately. Holding EOF until the fixture
// releases it prevents a fake process exit racing the Result being asserted.
struct RecordedProcesses {
    recorder: RecordingProcessSpawner,
    stdout_guards: Arc<Mutex<Vec<mpsc::Sender<()>>>>,
}

impl RecordedProcesses {
    fn spawn_count(&self) -> usize {
        self.recorder.spawn_count()
    }
}

struct LiveRecordingSpawner {
    fail_spawn: bool,
    recorder: RecordingProcessSpawner,
    stdout_guards: Weak<Mutex<Vec<mpsc::Sender<()>>>>,
}

struct HeldStdout(mpsc::Receiver<()>);

impl Read for HeldStdout {
    fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
        let _ = self.0.recv();
        Ok(0)
    }
}

struct HeldChild {
    child: Box<dyn ChildProcess>,
    stdout: Option<mpsc::Receiver<()>>,
}

impl ChildProcess for HeldChild {
    fn id(&self) -> u32 {
        self.child.id()
    }
    fn take_stdout(&mut self) -> Option<Box<dyn BufRead + Send>> {
        self.stdout
            .take()
            .map(|rx| Box::new(BufReader::new(HeldStdout(rx))) as Box<dyn BufRead + Send>)
    }
    fn take_stderr(&mut self) -> Option<Box<dyn BufRead + Send>> {
        self.child.take_stderr()
    }
    fn take_stdin(&mut self) -> Option<Box<dyn Write + Send>> {
        self.child.take_stdin()
    }
    fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        self.child.try_wait()
    }
    fn kill(&mut self) -> std::io::Result<()> {
        self.child.kill()
    }
}

impl ProcessSpawner for LiveRecordingSpawner {
    fn spawn(&self, config: SpawnConfig) -> Result<Box<dyn ChildProcess>, String> {
        let child = self.recorder.spawn(config)?;
        if self.fail_spawn {
            return Err("fixture cold spawn refused".into());
        }
        let (tx, rx) = mpsc::channel();
        self.stdout_guards
            .upgrade()
            .ok_or("fixture process guard dropped")?
            .lock()
            .unwrap()
            .push(tx);
        Ok(Box::new(HeldChild {
            child,
            stdout: Some(rx),
        }))
    }
    fn run(&self, config: SpawnConfig) -> Result<CommandOutput, String> {
        self.recorder.run(config)
    }
}

fn orchestrator(temp: &TempDir, db: Arc<LocalDb>) -> (Orchestrator, RecordedProcesses) {
    orchestrator_with_credential(temp, db, Some(ClaudeAuth::ApiKey("test-key".to_string())))
}

/// [`orchestrator`], with the account made optional so one test can exercise a
/// launch refused after the hold claims its successor but before spawning.
fn orchestrator_with_credential(
    temp: &TempDir,
    db: Arc<LocalDb>,
    claude_auth: Option<ClaudeAuth>,
) -> (Orchestrator, RecordedProcesses) {
    orchestrator_with_spawn_failure(temp, db, claude_auth, false)
}

fn orchestrator_with_spawn_failure(
    temp: &TempDir,
    db: Arc<LocalDb>,
    claude_auth: Option<ClaudeAuth>,
    fail_spawn: bool,
) -> (Orchestrator, RecordedProcesses) {
    build_orchestrator(temp, db, claude_auth, fail_spawn, None)
}

fn build_orchestrator(
    temp: &TempDir,
    db: Arc<LocalDb>,
    claude_auth: Option<ClaudeAuth>,
    fail_spawn: bool,
    homes: Option<TempHomes>,
) -> (Orchestrator, RecordedProcesses) {
    let search_path = tempfile::Builder::new()
        .prefix("search-")
        .tempdir_in(temp.path())
        .unwrap()
        .keep();
    let search_index = Arc::new(SearchIndex::open_or_create(search_path).unwrap());
    let db_state = Arc::new(DbState::new(db, search_index));
    let recorder = RecordedProcesses {
        recorder: RecordingProcessSpawner::new(),
        stdout_guards: Arc::new(Mutex::new(Vec::new())),
    };
    let mut git = MockGitClient::new();
    git.expect_rev_parse().returning(|repo, args| {
        cairn_platform::services::git::GitClient::rev_parse(
            &cairn_platform::services::git::RealGitClient,
            repo,
            args,
        )
    });
    git.expect_run().times(0..).returning(|_, _| {
        Ok(GitOutput {
            success: true,
            stdout: String::new(),
            stderr: String::new(),
        })
    });
    let services = Arc::new(
        TestServicesBuilder::new()
            .with_process(LiveRecordingSpawner {
                fail_spawn,
                recorder: recorder.recorder.clone(),
                stdout_guards: Arc::downgrade(&recorder.stdout_guards),
            })
            .with_git(git)
            .build(),
    );
    let config_dir = temp.path().join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    std::fs::create_dir_all(config_dir.join("recipes")).unwrap();

    // A planted managed release, so the launch never waits on an install. The
    // recording spawner never executes it.
    let process_state = Arc::new(AgentProcessState::default());
    let managed =
        cairn_models::managed::testing::tools_with_claude(&temp.path().join("managed"), "exit 0");

    let credential_store = claude_auth.map(|claude_auth| {
        CredentialStore::from_user_identity(&UserIdentity {
            user_id: "test-user".to_string(),
            email: "test@example.com".to_string(),
            name: "Test User".to_string(),
            claude_auth: Some(claude_auth),
            codex_auth: None,
            github_token: None,
        })
    });

    let mut builder = Orchestrator::builder(
        db_state,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .boot_at(0)
    .process_state(process_state)
    .managed_tools(managed)
    .credential_store(credential_store);
    if let Some(homes) = homes {
        builder = builder.subscriptions(Arc::new(homes));
    }
    (builder.build(), recorder)
}

async fn fixture() -> (TempDir, Arc<LocalDb>, Orchestrator, RecordedProcesses) {
    let (temp, db) = seeded().await;
    let (orch, recorder) = orchestrator(&temp, db.clone());
    (temp, db, orch, recorder)
}

/// [`fixture`], with subscription support, so a signed-in managed Claude
/// account can launch rather than being refused as a test build refuses it.
async fn subscribed_fixture() -> (
    TempDir,
    Arc<LocalDb>,
    Orchestrator,
    RecordedProcesses,
    TempHomes,
) {
    let (temp, db) = seeded().await;
    let homes = TempHomes::new(temp.path().join("claude-profiles"));
    let (orch, recorder) = build_orchestrator(
        &temp,
        db.clone(),
        Some(ClaudeAuth::ApiKey("test-key".to_string())),
        false,
        Some(homes.clone()),
    );
    (temp, db, orch, recorder, homes)
}

async fn seeded() -> (TempDir, Arc<LocalDb>) {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let root = temp.path().to_string_lossy().replace('\'', "''");
    let snapshot = json!({
        "recipe": {
            "id": "hold", "name": "Hold", "trigger": "manual",
            "nodes": [
                {"id":"trigger","name":"Trigger","nodeType":"trigger","position":{"x":0,"y":0}},
                {"id":"a","name":"A","nodeType":"agent","position":{"x":0,"y":1}},
                {"id":"output","name":"Output","nodeType":"artifact","position":{"x":1,"y":1},
                 "artifactConfig":{"name":"result","schema":{"type":"object"},"confirmPolicy":"auto"}},
                {"id":"b","name":"B","nodeType":"agent","position":{"x":0,"y":2}}
            ],
            "edges": [
                {"id":"start","edgeType":"control","sourceNodeId":"trigger","sourceHandle":"control-out","targetNodeId":"a","targetHandle":"control-in"},
                {"id":"next","edgeType":"control","sourceNodeId":"a","sourceHandle":"control-out","targetNodeId":"b","targetHandle":"control-in"},
                {"id":"out","edgeType":"context","sourceNodeId":"a","sourceHandle":"context-out","targetNodeId":"output","targetHandle":"context-in"}
            ]
        },
        "agents":{}, "skills":{}, "tools":{},
        "triggerContext":{"projectId":"project","issueId":"issue","triggerType":"manual"},
        "createdAt":0
    }).to_string().replace('\'', "''");
    db.execute_script(format!("
        INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
          VALUES('project','default','Hold','hold','{root}',1,1);
        INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
          VALUES('issue','project',1,'Held work','active',1,1);
        INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
          VALUES('exec','hold','issue','project','running',1,1,'{snapshot}');
        INSERT INTO jobs(id, execution_id, recipe_node_id, project_id, issue_id, status,
                         uri_segment, node_name, created_at, updated_at)
          VALUES('a','exec','a','project','issue','running','a','A',1,1),
                ('b','exec','b','project','issue','pending','b','B',1,1);
        INSERT INTO sessions(id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
          VALUES('session','a','claude','claude-session','open',1,2000000000,2000000000);
        INSERT INTO runs(id, project_id, issue_id, job_id, session_id, status, created_at, updated_at, start_mode)
          VALUES('run','project','issue','a','session','live',1,1,'resume');
        INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
          VALUES('turn','session','run','a',1,'running','initial',1,1);
        UPDATE jobs SET current_session_id='session', current_turn_id='turn' WHERE id='a';
    ")).await.unwrap();
    (temp, db)
}

fn result(orch: &Orchestrator, db: &Arc<LocalDb>, run: &str, text: &str, is_error: bool, now: i64) {
    let runtime = claude_runtime(
        orch,
        &orch.services.emitter,
        run,
        Some("session".into()),
        db.clone(),
    );
    let payload = if is_error {
        json!({"type":"result","subtype":"success","is_error":true,
               "api_error_status":429,"terminal_reason":"api_error","result":text})
    } else {
        json!({"type":"result","subtype":"success","is_error":false,"result":text})
    };
    dispatch_claude_result(
        runtime.host.as_ref(),
        is_error,
        &payload,
        Default::default(),
        now,
    );
}

async fn hold(orch: &Orchestrator, db: &Arc<LocalDb>, text: &str) -> ProviderLimitHold {
    result(orch, db, "run", text, true, OBSERVED_AT);
    let holds = load_active_provider_limit_holds(db).await.unwrap();
    assert_eq!(
        holds.len(),
        1,
        "the actual terminal Result must arm one durable hold"
    );
    holds.into_iter().next().unwrap()
}

// The yield and its hold are one transaction. With head ownership broken, the
// hold refuses after the yield statement already ran inside that transaction, so
// a non-atomic implementation would leave a provider-yielded head with no hold.
#[tokio::test]
async fn a_failed_hold_write_never_leaves_an_unowned_provider_yield() {
    let (_temp, db, orch, _recorder) = fixture().await;
    db.execute("UPDATE jobs SET current_turn_id=NULL WHERE id='a'", ())
        .await
        .unwrap();
    result(&orch, &db, "run", LIMIT, true, OBSERVED_AT);

    assert!(load_active_provider_limit_holds(&db)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        common::scalar_i64_by_id(
            &db,
            "SELECT COUNT(*) FROM turns t WHERE t.job_id=?1 AND t.state='yielded'
               AND t.yield_reason='provider_limit'
               AND NOT EXISTS (SELECT 1 FROM provider_limit_holds h
                               WHERE h.turn_id=t.id AND h.state='active')",
            "a",
        )
        .await,
        0,
        "no provider-yielded head may exist without an active hold"
    );
    // The refused turn is unfinished and resumable, not a completion.
    assert_eq!(
        text(&db, "SELECT state FROM turns WHERE id=?1", "turn").await,
        "interrupted"
    );
    assert_eq!(
        text(&db, "SELECT end_reason FROM turns WHERE id=?1", "turn").await,
        "provider_depleted"
    );
    if let Err(error) = system_wake_after_failed_hold(&orch, &db).await {
        assert!(
            !error.contains("requires an explicit continuation"),
            "a failed hold with no tool in flight must stay wake-resumable: {error}"
        );
    }
}

#[tokio::test]
async fn a_failed_hold_write_with_a_tool_in_flight_waits_for_an_explicit_continue() {
    let (_temp, db, orch, _recorder) = fixture().await;
    two_accounts(&orch, &db).await;
    db.execute("UPDATE jobs SET current_turn_id=NULL WHERE id='a'", ())
        .await
        .unwrap();
    read_stream(&orch, &db, TOOL_IN_FLIGHT);

    assert!(load_active_provider_limit_holds(&db)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        text(&db, "SELECT state FROM turns WHERE id=?1", "turn").await,
        "interrupted"
    );
    assert_eq!(
        text(&db, "SELECT end_reason FROM turns WHERE id=?1", "turn").await,
        "provider_depleted_tool_in_flight"
    );
    let error = system_wake_after_failed_hold(&orch, &db)
        .await
        .expect_err("a system wake must not resume a turn whose tool call may have run");
    assert_eq!(
        error,
        "a tool call may already have run when the provider limit cut the turn; \
         this job requires an explicit continuation."
    );
    assert_eq!(turns(&db).await, 1);

    let refused = continue_job_impl(
        cairn_core::models::WakeCause::Addressed,
        &orch,
        "a",
        None,
        None,
        None,
    )
    .expect_err("another agent's message must not resume it either");
    assert!(refused.contains("explicit continuation"), "{refused}");
    assert_eq!(turns(&db).await, 1);

    continue_job_impl(
        cairn_core::models::WakeCause::Operator,
        &orch,
        "a",
        None,
        None,
        None,
    )
    .unwrap();
    assert_eq!(turns(&db).await, 2);
}

async fn system_wake_after_failed_hold(orch: &Orchestrator, db: &LocalDb) -> Result<(), String> {
    db.execute("UPDATE jobs SET current_turn_id='turn' WHERE id='a'", ())
        .await
        .unwrap();
    continue_job_impl(
        cairn_core::models::WakeCause::System,
        orch,
        "a",
        None,
        None,
        None,
    )
    .map(|_| ())
}

async fn text(db: &LocalDb, sql: &'static str, id: &str) -> String {
    common::scalar_text_by_id(db, sql, id).await.unwrap()
}

async fn turns(db: &LocalDb) -> i64 {
    common::scalar_i64_by_id(db, "SELECT COUNT(*) FROM turns WHERE job_id=?1", "a").await
}

// Enqueue and promotion are separate production boundaries. Observe the durable
// admission result, rather than racing the detached promoter or sleeping for an
// assumed launch duration. The deadline only bounds a broken fixture.
async fn await_admission(orch: &Orchestrator, job: &str, expected: &str) {
    promote_private_lanes_for_test(orch);
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let state = common::scalar_text_by_id(
                &orch.db.local,
                "SELECT r.state FROM runtime_admission_requests r
                 JOIN prepared_ordinary_launches p USING(request_id)
                 WHERE p.job_id=?1 ORDER BY r.enqueue_seq DESC LIMIT 1",
                job,
            )
            .await;
            if state.as_deref() == Some(expected) {
                break;
            }
            if state.as_deref() == Some("failed") && expected != "failed" {
                let detail = common::scalar_text_by_id(
                    &orch.db.local,
                    "SELECT r.failure_detail FROM runtime_admission_requests r
                     JOIN prepared_ordinary_launches p USING(request_id)
                     WHERE p.job_id=?1 ORDER BY r.enqueue_seq DESC LIMIT 1",
                    job,
                )
                .await;
                panic!("admission failed for {job}: {detail:?}");
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("admission for {job} did not reach {expected}"));
}

async fn assert_held(db: &LocalDb) {
    assert_eq!(
        text(db, "SELECT state FROM turns WHERE id=?1", "turn").await,
        "yielded"
    );
    assert_eq!(
        text(db, "SELECT yield_reason FROM turns WHERE id=?1", "turn").await,
        "provider_limit"
    );
    assert_eq!(
        text(db, "SELECT current_turn_id FROM jobs WHERE id=?1", "a").await,
        "turn"
    );
    assert_eq!(
        text(db, "SELECT status FROM jobs WHERE id=?1", "a").await,
        "running"
    );
    let status = db
        .read(|conn| Box::pin(async move { recompute_job_status_conn(conn, "a").await }))
        .await
        .unwrap();
    assert_eq!(status, JobStatus::Running);
    assert!(!cairn_workflow::advancement::issue_settled(db, "issue")
        .await
        .unwrap());
}

#[tokio::test]
async fn resolution_claims_and_launches_exactly_one_successor() {
    let (_temp, db, orch, recorder) = fixture().await;
    let hold = hold(&orch, &db, LIMIT).await;
    assert_eq!(hold.retry_not_before, Some(RESET_AT));
    assert_eq!(hold.boundary_source, "result_text");
    assert_held(&db).await;
    assert_eq!(hold.due_at(RESET_AT - 1), None);
    let due = hold.next_due_at().unwrap();
    assert!(!resolve_provider_limit_hold(&orch, &hold, due - 1)
        .await
        .unwrap());
    assert_eq!(turns(&db).await, 1);
    assert_eq!(recorder.spawn_count(), 0);
    assert_eq!(
        supersede_orphaned_provider_limit_holds(&db, RESET_AT)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        text(
            &db,
            "SELECT state FROM provider_limit_holds WHERE id=?1",
            &hold.id
        )
        .await,
        "active"
    );
    assert!(resolve_provider_limit_hold(&orch, &hold, due)
        .await
        .unwrap());
    assert_eq!(turns(&db).await, 2);
    assert_eq!(common::scalar_i64_by_id(&db, "SELECT COUNT(*) FROM turns WHERE job_id=?1 AND start_reason='wait_resolved' AND predecessor_id='turn'", "a").await, 1);
    assert_eq!(
        text(
            &db,
            "SELECT state FROM provider_limit_holds WHERE id=?1",
            &hold.id
        )
        .await,
        "resolved"
    );
    assert!(!resolve_provider_limit_hold(&orch, &hold, due + 1)
        .await
        .unwrap());
    assert_eq!(turns(&db).await, 2);
    await_admission(&orch, "a", "active").await;
    assert_eq!(recorder.spawn_count(), 1);
}

/// Add a managed Claude account through the operator's path.
fn managed_account(orch: &Orchestrator, label: &str) -> String {
    orch.add_account(
        cairn_core::credentials::ApiProvider::Anthropic,
        label.to_string(),
        cairn_core::credentials::ProviderAuth::ClaudeProfile { oauth: None },
        None,
    )
    .unwrap()
    .id
}

async fn pin_session(db: &LocalDb, account: &str) {
    db.execute(
        "UPDATE sessions SET account_id=?1 WHERE id='session'",
        params![account],
    )
    .await
    .unwrap();
}

/// Two managed Claude accounts, with the session pinned to the first.
async fn two_accounts(orch: &Orchestrator, db: &LocalDb) -> (String, String) {
    let [exhausted, replacement] =
        ["Work Max", "Personal Max"].map(|label| managed_account(orch, label));
    pin_session(db, &exhausted).await;
    (exhausted, replacement)
}

/// Stream a recorded Claude stdout through the production reader and host.
fn read_stream(orch: &Orchestrator, db: &Arc<LocalDb>, stdout: &'static str) {
    let runtime = claude_runtime(
        orch,
        &orch.services.emitter,
        "run",
        Some("session".into()),
        db.clone(),
    );
    let db = db.clone();
    std::thread::spawn(move || {
        cairn_session::backends::claude::ClaudeRuntime::reader_thread(
            &runtime,
            "run",
            Some("session".into()),
            None,
            false,
            Box::new(std::io::Cursor::new(stdout.as_bytes())),
            None,
            db,
        )
    })
    .join()
    .expect("reader thread");
}

const TOOL_IN_FLIGHT: &str =
    include_str!("../../../cairn-session/tests/fixtures/claude_limit_tool_in_flight.jsonl");
const TOOL_ANSWERED: &str =
    include_str!("../../../cairn-session/tests/fixtures/claude_limit_tool_answered.jsonl");

async fn only_hold(db: &LocalDb) -> ProviderLimitHold {
    let holds = load_active_provider_limit_holds(db).await.unwrap();
    assert_eq!(holds.len(), 1, "the refusal must arm one durable hold");
    holds.into_iter().next().unwrap()
}

// Recorded 2026-09-03: a tool_use whose result never reached the stream before
// the 429. The account still fails over, but the work waits for an operator,
// because the CLI may already have run the tool.
#[tokio::test]
async fn a_tool_in_flight_holds_without_a_timer() {
    let (_temp, db, orch, recorder) = fixture().await;
    let (exhausted, replacement) = two_accounts(&orch, &db).await;
    read_stream(&orch, &db, TOOL_IN_FLIGHT);

    let hold = only_hold(&db).await;
    assert_eq!(hold.resume_gate.as_deref(), Some("tool_in_flight"));
    assert_eq!(hold.boundary_source, "account_switch");
    assert_eq!(hold.account_id.as_deref(), Some(exhausted.as_str()));
    assert_eq!(
        text(
            &db,
            "SELECT account_id FROM sessions WHERE id=?1",
            "session"
        )
        .await,
        replacement,
        "failover bookkeeping still runs"
    );
    assert_held(&db).await;
    assert_eq!(hold.next_due_at(), None);
    for now in [OBSERVED_AT, RESET_AT, i64::MAX] {
        assert!(!resolve_provider_limit_hold(&orch, &hold, now)
            .await
            .unwrap());
    }
    assert_eq!(turns(&db).await, 1);
    assert_eq!(recorder.spawn_count(), 0);

    let refused = continue_job_impl(
        cairn_core::models::WakeCause::Addressed,
        &orch,
        "a",
        None,
        None,
        None,
    )
    .expect_err("another agent's message must not release the gated hold");
    assert!(refused.contains("explicit continuation"), "{refused}");
    assert_eq!(turns(&db).await, 1);

    // One explicit continue is authoritative over the gated hold, which then has
    // no head left to own.
    continue_job_impl(
        cairn_core::models::WakeCause::Operator,
        &orch,
        "a",
        None,
        None,
        None,
    )
    .unwrap();
    assert_eq!(turns(&db).await, 2);
    assert!(!resolve_provider_limit_hold(&orch, &hold, i64::MAX)
        .await
        .unwrap());
    assert_eq!(
        supersede_orphaned_provider_limit_holds(&db, RESET_AT)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        text(
            &db,
            "SELECT state FROM provider_limit_holds WHERE id=?1",
            &hold.id
        )
        .await,
        "superseded"
    );
}

/// A live process mid-turn on `account`, so stdout EOF reads as the process
/// exiting under the turn rather than as a host-initiated stop.
fn register_live_process(orch: &Orchestrator, account: &str) {
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::test_handle(
        Some("session"),
        Some("a"),
    );
    handle.account_id = Some(account.to_string());
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run".to_string(), handle);
    orch.process_state.begin_turn("run", "turn");
}

// Acceptance 3. The CLI reports a blocking limit and exits before any terminal
// result. That is the same refusal a terminal 429 is: the account fails over and
// the work resumes on the replacement through the same hold, with no crash and
// no operator input.
#[tokio::test]
async fn a_blocking_rate_limit_exit_without_a_result_holds_and_fails_over() {
    let (_temp, db, orch, _recorder) = fixture().await;
    let (exhausted, replacement) = two_accounts(&orch, &db).await;
    register_live_process(&orch, &exhausted);
    read_stream(
        &orch,
        &db,
        r#"{"type":"rate_limit_event","rate_limit_info":{"status":"rejected","resetsAt":4102444800}}"#,
    );

    let hold = only_hold(&db).await;
    assert_eq!(hold.boundary_source, "account_switch");
    assert_eq!(hold.resume_gate, None);
    assert_eq!(hold.account_id.as_deref(), Some(exhausted.as_str()));
    assert_held(&db).await;
    assert_eq!(
        text(
            &db,
            "SELECT account_id FROM sessions WHERE id=?1",
            "session"
        )
        .await,
        replacement
    );
    assert_eq!(
        text(&db, "SELECT status FROM runs WHERE id=?1", "run").await,
        "exited",
        "a held exit is not a crash"
    );
    assert_eq!(
        common::scalar_i64_by_id(
            &db,
            "SELECT COUNT(*) FROM runs WHERE id=?1 AND exit_reason IS NOT NULL",
            "run"
        )
        .await,
        0
    );
    let now = chrono::Utc::now().timestamp();
    assert!(resolve_provider_limit_hold(&orch, &hold, now)
        .await
        .unwrap());
    assert_eq!(common::scalar_i64_by_id(&db, "SELECT COUNT(*) FROM turns WHERE job_id=?1 AND start_reason='wait_resolved' AND predecessor_id='turn'", "a").await, 1);
}

/// A blocking limit whose reset is far off: 2100-01-01.
const FAR_RESET: i64 = 4102444800;
const BLOCKING_LIMIT: &str =
    r#"{"type":"rate_limit_event","rate_limit_info":{"status":"rejected","resetsAt":4102444800}}"#;

// cairn/5378, the 10-21 shape: the only account hits its limit, so nothing can
// take the work and it holds for the declared reset. The operator then adds an
// account. That change, not the reset and not a message, releases the hold, and
// the work continues once on the account just added.
#[tokio::test]
async fn an_added_account_releases_a_limit_held_session_before_its_reset() {
    let (_temp, db, orch, recorder, homes) = subscribed_fixture().await;
    let exhausted = managed_account(&orch, "Work Max");
    homes.sign_in(&exhausted);
    pin_session(&db, &exhausted).await;
    register_live_process(&orch, &exhausted);
    read_stream(&orch, &db, BLOCKING_LIMIT);

    let hold = only_hold(&db).await;
    assert_eq!(
        hold.boundary_source, "rate_limit_event",
        "with one account there is nothing to fail over to"
    );
    assert_eq!(hold.resume_gate, None);
    let due = hold.next_due_at().expect("a timed hold");
    assert!((FAR_RESET..=FAR_RESET + 120).contains(&due), "{due}");
    let now = chrono::Utc::now().timestamp();
    assert!(
        !resolve_provider_limit_hold(&orch, &hold, now)
            .await
            .unwrap(),
        "its clock is far from due"
    );
    assert_held(&db).await;
    assert_eq!(recorder.spawn_count(), 0);

    let added = managed_account(&orch, "Personal Max");
    homes.sign_in(&added);
    assert!(
        release_on_supply_change(&orch, &hold, now).await.unwrap(),
        "an account that can serve the work releases the hold"
    );
    assert_eq!(
        text(
            &db,
            "SELECT state FROM provider_limit_holds WHERE id=?1",
            &hold.id
        )
        .await,
        "resolved"
    );
    assert_eq!(turns(&db).await, 2);
    assert_eq!(common::scalar_i64_by_id(&db, "SELECT COUNT(*) FROM turns WHERE job_id=?1 AND start_reason='wait_resolved' AND predecessor_id='turn'", "a").await, 1);
    assert_eq!(
        text(
            &db,
            "SELECT s.account_id FROM jobs j JOIN sessions s ON s.id=j.current_session_id WHERE j.id=?1",
            "a"
        )
        .await,
        added,
        "the session leaves {exhausted} for the account just added"
    );
    assert_eq!(
        common::scalar_i64_by_id(
            &db,
            "SELECT COUNT(*) FROM events WHERE run_id=?1
               AND data LIKE '%\"kind\":\"provider_limit_resolved\"%'
               AND data LIKE '%\"trigger\":\"supply_changed\"%'",
            "run"
        )
        .await,
        1,
        "the transcript says the accounts, not the reset, released it"
    );

    await_admission(&orch, "a", "active").await;
    let spawned = recorder.recorder.spawned();
    assert_eq!(spawned.len(), 1, "the work continues exactly once");
    let home = spawned[0].env.get("CLAUDE_CONFIG_DIR");
    assert!(
        home.is_some_and(|home| home.contains(added.as_str())),
        "it launches in the added account's home: {home:?}"
    );
}

// A hold gated on the operator is not a supply question, so a new account does
// not release it: resuming could run the unanswered tool call a second time.
#[tokio::test]
async fn an_added_account_does_not_release_a_tool_in_flight_hold() {
    let (_temp, db, orch, recorder, homes) = subscribed_fixture().await;
    let exhausted = managed_account(&orch, "Work Max");
    homes.sign_in(&exhausted);
    pin_session(&db, &exhausted).await;
    read_stream(&orch, &db, TOOL_IN_FLIGHT);

    let hold = only_hold(&db).await;
    assert_eq!(hold.resume_gate.as_deref(), Some("tool_in_flight"));

    let added = managed_account(&orch, "Personal Max");
    homes.sign_in(&added);
    let now = chrono::Utc::now().timestamp();
    assert!(!release_on_supply_change(&orch, &hold, now).await.unwrap());
    assert_held(&db).await;
    assert_eq!(turns(&db).await, 1);
    assert_eq!(recorder.spawn_count(), 0);
    assert_eq!(
        text(
            &db,
            "SELECT state FROM provider_limit_holds WHERE id=?1",
            &hold.id
        )
        .await,
        "active"
    );
}

// The credits shape: the CLI's synthetic credits message, then a generic error
// result with no 429 status. It fails over through the hold like any limit.
#[tokio::test]
async fn a_credits_message_before_a_generic_error_holds() {
    let (_temp, db, orch, _recorder) = fixture().await;
    let (exhausted, replacement) = two_accounts(&orch, &db).await;
    register_live_process(&orch, &exhausted);
    read_stream(
        &orch,
        &db,
        concat!(
            r#"{"type":"assistant","uuid":"a1","session_id":"s1","is_api_error_message":true,"api_error_status":429,"error_details":"credits_required","message":{"role":"assistant","model":"<synthetic>","content":[{"type":"text","text":"Manage credits with /usage-credits"}]}}"#,
            "\n",
            r#"{"type":"result","subtype":"success","session_id":"s1","is_error":true,"result":"You're out of usage credits."}"#,
        ),
    );

    let hold = only_hold(&db).await;
    assert_eq!(hold.boundary_source, "account_switch");
    assert_held(&db).await;
    assert_eq!(
        text(
            &db,
            "SELECT account_id FROM sessions WHERE id=?1",
            "session"
        )
        .await,
        replacement
    );
    // The hold is state, not a transcript row: it names the refused account,
    // and that account's own hold says why, which the chat line reads.
    assert_eq!(hold.account_id.as_deref(), Some(exhausted.as_str()));
    let held = orch
        .provider_usage_pool("claude", None)
        .accounts
        .into_iter()
        .find(|account| account.account_id == exhausted)
        .and_then(|account| account.held)
        .expect("the exhausted account is held");
    assert_eq!(
        held.kind,
        cairn_models::types::usage::AccountHoldKind::Credits
    );
    assert_eq!(
        common::scalar_i64_by_id(
            &db,
            "SELECT COUNT(*) FROM events WHERE run_id=?1 AND event_type='system:message'",
            "run"
        )
        .await,
        0,
        "arming the hold writes no notice"
    );
}

#[tokio::test]
async fn an_answered_tool_call_fails_over_and_resumes_on_its_own() {
    let (_temp, db, orch, _recorder) = fixture().await;
    two_accounts(&orch, &db).await;
    read_stream(&orch, &db, TOOL_ANSWERED);

    let hold = only_hold(&db).await;
    assert_eq!(hold.resume_gate, None);
    assert_eq!(hold.boundary_source, "account_switch");
    assert!(hold.next_due_at().is_some());
    assert_held(&db).await;
}

// A limit on one account is a reason to wait only when no other account can take
// the work. With an eligible replacement, the session is repinned and the hold is
// due immediately rather than at the exhausted account's reset.
#[tokio::test]
async fn a_limit_with_an_eligible_replacement_switches_accounts_and_resumes_now() {
    let (_temp, db, orch, _recorder) = fixture().await;
    let (exhausted, replacement) = two_accounts(&orch, &db).await;

    let hold = hold(&orch, &db, LIMIT).await;
    assert_eq!(hold.boundary_source, "account_switch");
    assert_eq!(hold.retry_not_before, Some(OBSERVED_AT));
    assert_eq!(
        hold.next_due_at(),
        Some(OBSERVED_AT),
        "a switch is not jittered"
    );
    assert_eq!(hold.account_id.as_deref(), Some(exhausted.as_str()));
    assert_held(&db).await;
    let pinned = text(
        &db,
        "SELECT account_id FROM sessions WHERE id=?1",
        "session",
    )
    .await;
    assert_ne!(
        pinned, exhausted,
        "the session must leave the exhausted account"
    );
    assert_eq!(pinned, replacement);

    assert!(resolve_provider_limit_hold(&orch, &hold, OBSERVED_AT)
        .await
        .unwrap());
    assert_eq!(common::scalar_i64_by_id(&db, "SELECT COUNT(*) FROM turns WHERE job_id=?1 AND start_reason='wait_resolved' AND predecessor_id='turn'", "a").await, 1);
    assert!(!resolve_provider_limit_hold(&orch, &hold, OBSERVED_AT + 1)
        .await
        .unwrap());
    // Test builds carry no subscription support, so admission refuses to launch a
    // managed profile; launching the claimed turn is covered by the other holds.
}

#[tokio::test]
async fn restart_reloads_the_yielded_hold_and_resumes_once() {
    let (temp, db, orch, recorder) = fixture().await;
    let original = hold(&orch, &db, LIMIT).await;
    finalize_run(&orch, "run", RunStatus::Exited);
    assert_held(&db).await;
    drop(orch);
    assert_eq!(recorder.spawn_count(), 0);
    let (restarted, recorder) = orchestrator(&temp, db.clone());
    assert_held(&db).await;
    let holds = load_active_provider_limit_holds(&db).await.unwrap();
    assert_eq!(holds.len(), 1);
    assert_eq!(holds[0].id, original.id);
    let due = holds[0].next_due_at().unwrap();
    assert!(resolve_provider_limit_hold(&restarted, &holds[0], due)
        .await
        .unwrap());
    assert!(!resolve_provider_limit_hold(&restarted, &holds[0], due + 1)
        .await
        .unwrap());
    assert_eq!(turns(&db).await, 2);
    await_admission(&restarted, "a", "active").await;
    assert_eq!(recorder.spawn_count(), 1);
}

#[tokio::test]
async fn operator_stop_cancels_hold_but_explicit_resume_still_runs() {
    let (_temp, db, orch, recorder) = fixture().await;
    let hold = hold(&orch, &db, LIMIT).await;
    stop_job(&orch, "a").unwrap();
    assert_eq!(
        text(&db, "SELECT state FROM turns WHERE id=?1", "turn").await,
        "cancelled"
    );
    assert_eq!(
        text(
            &db,
            "SELECT state FROM provider_limit_holds WHERE id=?1",
            &hold.id
        )
        .await,
        "cancelled"
    );
    assert!(
        !resolve_provider_limit_hold(&orch, &hold, hold.next_due_at().unwrap())
            .await
            .unwrap()
    );
    assert_eq!(turns(&db).await, 1);
    assert_eq!(recorder.spawn_count(), 0);
    continue_job_impl(
        cairn_core::models::WakeCause::Operator,
        &orch,
        "a",
        None,
        None,
        None,
    )
    .unwrap();
    assert_eq!(turns(&db).await, 2);
    await_admission(&orch, "a", "active").await;
    assert_eq!(recorder.spawn_count(), 1);
}

#[tokio::test]
async fn duplicate_results_coalesce_and_keep_the_later_reset() {
    let (_temp, db, orch, recorder) = fixture().await;
    let first = hold(&orch, &db, LIMIT).await;
    let second = hold(
        &orch,
        &db,
        "You've hit your session limit · resets 3:40pm (America/New_York)",
    )
    .await;
    assert_eq!(first.id, second.id);
    assert_eq!(second.observed_count, 2);
    assert_eq!(second.retry_not_before, Some(RESET_AT + 3600));
    assert_eq!(
        common::scalar_i64_by_id(
            &db,
            "SELECT COUNT(*) FROM provider_limit_holds WHERE job_id=?1",
            "a"
        )
        .await,
        1
    );
    assert!(
        !resolve_provider_limit_hold(&orch, &first, first.next_due_at().unwrap())
            .await
            .unwrap()
    );
    assert!(
        resolve_provider_limit_hold(&orch, &second, second.next_due_at().unwrap())
            .await
            .unwrap()
    );
    assert_eq!(turns(&db).await, 2);
    await_admission(&orch, "a", "active").await;
    assert_eq!(recorder.spawn_count(), 1);
}

#[tokio::test]
async fn unknown_reset_guesses_no_reset_and_rechecks_on_a_bounded_clock() {
    let (_temp, db, orch, recorder) = fixture().await;
    let hold = hold(&orch, &db, "Usage limit reached").await;
    assert_eq!(hold.retry_not_before, None, "no reset is ever guessed");
    assert_eq!(hold.boundary_source, "unknown");
    // cairn/5378: it is not left waiting forever on an event that may never
    // come; it asks again a bounded interval after it last learned anything.
    let recheck = hold.updated_at + SUPPLY_RECHECK_SECS;
    assert_eq!(hold.next_due_at(), Some(recheck));
    assert_held(&db).await;
    for now in [hold.updated_at, recheck - 1] {
        assert_eq!(hold.due_at(now), None);
        assert!(!resolve_provider_limit_hold(&orch, &hold, now)
            .await
            .unwrap());
    }
    assert_eq!(hold.due_at(recheck), Some(recheck));
    assert_eq!(turns(&db).await, 1);
    assert_eq!(recorder.spawn_count(), 0);
}

#[tokio::test]
async fn cold_process_spawn_refusal_restores_the_held_head() {
    let (temp, db, orch, _recorder) = fixture().await;
    let hold = hold(&orch, &db, LIMIT).await;
    finalize_run(&orch, "run", RunStatus::Exited);
    assert_held(&db).await;
    drop(orch);
    let (orch, recorder) = orchestrator_with_spawn_failure(
        &temp,
        db.clone(),
        Some(ClaudeAuth::ApiKey("test-key".into())),
        true,
    );
    let due = hold.next_due_at().unwrap();
    let before = chrono::Utc::now().timestamp();
    assert!(resolve_provider_limit_hold(&orch, &hold, due)
        .await
        .unwrap());
    await_admission(&orch, "a", "failed").await;
    let after = chrono::Utc::now().timestamp();
    assert_eq!(
        recorder.spawn_count(),
        1,
        "failure must reach the cold spawn boundary"
    );
    assert_held(&db).await;
    let holds = load_active_provider_limit_holds(&db).await.unwrap();
    assert_eq!(holds.len(), 1);
    assert_eq!(holds[0].id, hold.id);
    assert_eq!(holds[0].launch_attempts, 1);
    assert!((before + 300..=after + 300).contains(&holds[0].retry_not_before.unwrap()));
    assert_eq!(
        text(&db, "SELECT status FROM jobs WHERE id=?1", "b").await,
        "pending"
    );
    assert_eq!(holds[0].resolved_at, None);
}
