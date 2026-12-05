//! Portable node scratch, end to end across physically separate machines
//! (cairn/5253), one test per acceptance item of the issue, and a holder's
//! machine as affinity rather than a lock (cairn/5784).
//!
//! Every machine here is a real, non-colocated `ExecutorRuntime` with its own
//! home, reaching the runner only over an HTTP object channel. The object
//! server is a thin HTTP shell around production: the reachable-pack builder
//! for the repository, the object plane's own delta validation and staging, and
//! cairn-core's own `scratch/*` router, so a test cannot pass against a second
//! implementation of what the runner serves. Batches go through the
//! agent-facing `run` tool, terminals through `write`.
//!
//! Like the other executor-cell suites these cannot run nested inside a Cairn
//! worktree fence, and each records a declared skip there (skip-manifest.toml).

use crate::common;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use base64::Engine;
use cairn_common::executor_protocol::{DeltaUploadReceipt, ObjectTransferCoordinate};
use cairn_core::internal::db::DbState;
use cairn_core::internal::mcp::handlers::run::handle_run;
use cairn_core::internal::mcp::handlers::write::handle_write;
use cairn_core::internal::mcp::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::object_plane::{
    content_sha256, object_fetch_refusal, open_runner_fetch, validate_pack_bytes,
    RunnerFetchRequest,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::services::testing::TestServicesBuilder;
use cairn_core::internal::services::{RealProcessSpawner, RealPtyFactory};
use cairn_core::internal::storage::{LocalDb, SearchIndex};
use cairn_core::models::{
    AgentSnapshot, ExecutionSnapshot, Fence, RecipeSnapshot, RecipeTrigger, TriggerContext,
    TriggerType,
};
use cairn_db::storage::RowExt;
use cairn_db::turso::params;
use serde::Deserialize;
use serde_json::{json, Value};
use tempfile::TempDir;

pub(crate) const MACHINE_A: &str = "scratch-a";
pub(crate) const MACHINE_B: &str = "scratch-b";
pub(crate) const OWNER: &str = "cairn://p/nsc/1/1/builder";
/// The run [`node`] seeds for [`OWNER`]'s job.
const OWNER_RUN: &str = "r-1";
const BRANCH: &str = "agent/NSC-1-builder-0";

#[derive(Clone)]
struct ObjectServer {
    orch: Orchestrator,
    repository: PathBuf,
    staging: PathBuf,
    delta: DeltaGate,
}

/// The door a delta upload reaches the runner through. Open, it lets every
/// upload straight on to the object plane; closed by a test, it holds the
/// upload there, already sent and unanswered, until the test opens it.
#[derive(Clone)]
pub(crate) struct DeltaGate {
    open: Arc<tokio::sync::watch::Sender<bool>>,
    arrived: Arc<tokio::sync::watch::Sender<Option<ObjectTransferCoordinate>>>,
}

impl DeltaGate {
    fn new() -> Self {
        Self {
            open: Arc::new(tokio::sync::watch::Sender::new(true)),
            arrived: Arc::new(tokio::sync::watch::Sender::new(None)),
        }
    }

    pub(crate) fn close(&self) {
        self.open.send_replace(false);
    }

    pub(crate) fn open(&self) {
        self.open.send_replace(true);
    }

    /// The coordinate of the last upload that reached the door, if any did.
    pub(crate) fn arrived(&self) -> Option<ObjectTransferCoordinate> {
        self.arrived.borrow().clone()
    }

    /// Wait for an upload to reach the door, and name it.
    pub(crate) async fn reached(&self) -> ObjectTransferCoordinate {
        let mut arrived = self.arrived.subscribe();
        let coordinate =
            tokio::time::timeout(Duration::from_secs(120), arrived.wait_for(Option::is_some))
                .await
                .expect("no delta upload reached the runner")
                .expect("the gate outlives its server")
                .clone();
        coordinate.expect("waited for an arrival")
    }
}

pub(crate) struct TwoMachines {
    pub temp: TempDir,
    pub orch: Orchestrator,
    pub db: Arc<LocalDb>,
    pub project_id: String,
    pub repository: PathBuf,
    pub base: String,
    pub delta: DeltaGate,
    /// Each machine's executor, held so both machines stay attached.
    pub _pools: Vec<cairn_exec::Fleet>,
}

fn git(repo: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

fn init_repo(repo: &Path, config: Option<&str>) -> String {
    std::fs::create_dir_all(repo).unwrap();
    git(repo, &["init", "-b", "main", "-q"]);
    git(repo, &["config", "user.email", "scratch@example.com"]);
    git(repo, &["config", "user.name", "Scratch"]);
    std::fs::write(repo.join("README.md"), "two machines\n").unwrap();
    if let Some(config) = config {
        std::fs::create_dir_all(repo.join(".cairn")).unwrap();
        std::fs::write(repo.join(".cairn/config.yaml"), config).unwrap();
    }
    git(repo, &["add", "."]);
    git(repo, &["commit", "-qm", "base"]);
    git(repo, &["rev-parse", "HEAD"])
}

async fn two_machines_with(config: Option<&str>) -> TwoMachines {
    let (temp, db) = common::migrated_db().await;
    let repository = temp.path().join("runner-repository");
    let base = init_repo(&repository, config);
    let db = Arc::new(db);
    let project_id = common::insert_project_with_repo(&db, "nsc", &repository).await;
    let search_index = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let services = Arc::new(
        TestServicesBuilder::new()
            .with_process(RealProcessSpawner)
            .with_pty_factory(RealPtyFactory)
            .build(),
    );
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(db.clone(), search_index)),
        services,
        temp.path().join("config"),
    )
    .boot_at(0)
    .build();
    common::load_fleet_settings(&orch);
    let server = ObjectServer {
        orch: orch.clone(),
        repository: repository.clone(),
        staging: temp.path().join("object-upload-staging"),
        delta: DeltaGate::new(),
    };
    let delta = server.delta.clone();
    let app = Router::new()
        .route("/fetch", post(fetch))
        .route("/delta", post(upload_delta))
        .with_state(server)
        .merge(common::scratch_routes(&orch));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let object_url = format!("http://{address}");
    let homes = [temp.path().join("home-a"), temp.path().join("home-b")];
    let pools = [MACHINE_A, MACHINE_B]
        .into_iter()
        .zip(&homes)
        .map(|(machine, home)| {
            common::attach_isolated_test_executor_as(
                &orch,
                machine,
                home.clone(),
                object_url.clone(),
                project_id.clone(),
            )
        })
        .collect();
    for machine in [MACHINE_A, MACHINE_B] {
        wait_for_machine_readings(&orch, machine).await;
    }
    TwoMachines {
        temp,
        orch,
        db,
        project_id,
        repository,
        base,
        delta,
        _pools: pools,
    }
}

// Attach establishes a link, not the first telemetry sample. Unselected
// placement needs the measured CPU and memory, including on a newly added host.
async fn wait_for_machine_readings(orch: &Orchestrator, machine: &str) {
    eventually(&format!("{machine} placement readings"), || {
        orch.fleet
            .inspect_executors(common::unix_time_ms())
            .iter()
            .any(|executor| {
                executor.health.identity.executor_id == machine
                    && executor.health.machine.cpu.value().is_some()
                    && executor.health.machine.memory.value().is_some()
                    && executor
                        .health
                        .host
                        .cpu_admission
                        .fresh(common::unix_time_ms())
            })
    })
    .await;
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FetchRequest {
    coordinate: ObjectTransferCoordinate,
    want_commit: String,
    #[serde(default)]
    have_commits: Vec<String>,
}

async fn fetch(
    State(server): State<ObjectServer>,
    headers: HeaderMap,
    Json(request): Json<FetchRequest>,
) -> Response {
    if !authenticated(&server, &headers)
        || !server
            .orch
            .object_plane
            .authorizes(&request.coordinate, &request.want_commit)
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    match open_runner_fetch(RunnerFetchRequest {
        repository: server.repository.clone(),
        scratch: server.repository.with_extension("fetch-scratch"),
        coordinate: request.coordinate,
        want_commit: request.want_commit,
        have_commits: request.have_commits,
        limits: Default::default(),
    })
    .await
    {
        Ok(stream) => stream.into_response(),
        Err(failure) => object_fetch_refusal(&failure),
    }
}

fn authenticated(server: &ObjectServer, headers: &HeaderMap) -> bool {
    headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .is_some_and(|token| {
            server
                .orch
                .object_plane
                .authenticate(token, common::unix_time_ms())
                .is_ok()
        })
}

/// The runner's delta route in the order the real one runs it: the upload's
/// credential and its request's grant, then the fleet's observation that the
/// result is uploading, then the [`DeltaGate`], so a held upload is an
/// authenticated, observed one in flight, then the content hash and the object
/// plane's own validation and staging. (The body is already buffered when the
/// gate holds it; the real route reads it after the observation too.)
async fn upload_delta(
    State(server): State<ObjectServer>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    };
    let Some(coordinate) = header("x-cairn-coordinate")
        .and_then(|encoded| {
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(encoded)
                .ok()
        })
        .and_then(|bytes| serde_json::from_slice::<ObjectTransferCoordinate>(&bytes).ok())
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let (Some(base_commit), Some(delta_commit), Some(content_hash)) = (
        header("x-cairn-base-commit"),
        header("x-cairn-delta-commit"),
        header("x-cairn-content-sha256"),
    ) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if !authenticated(&server, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let object_plane = &server.orch.object_plane;
    if !object_plane.authorizes(&coordinate, &base_commit) {
        let reason = object_plane.request_refusal_reason(&coordinate);
        return (StatusCode::FORBIDDEN, reason).into_response();
    }
    let delta_bytes = header("content-length").and_then(|length| length.parse().ok());
    server.orch.fleet.observe_result_upload(
        &coordinate.request_id,
        &coordinate.attempt_id,
        delta_bytes,
    );
    server.delta.arrived.send_replace(Some(coordinate.clone()));
    let _ = server.delta.open.subscribe().wait_for(|open| *open).await;
    if content_sha256(&body) != content_hash {
        return StatusCode::UNPROCESSABLE_ENTITY.into_response();
    }
    let Ok(validated) = validate_pack_bytes(body.to_vec()) else {
        return StatusCode::UNPROCESSABLE_ENTITY.into_response();
    };
    let receipt_id = content_sha256(
        &serde_json::to_vec(&(&coordinate, &base_commit, &delta_commit, &content_hash)).unwrap(),
    );
    let receipt = DeltaUploadReceipt {
        receipt_id,
        coordinate,
        base_commit,
        delta_commit,
        content_hash,
        pack_checksum: validated.pack_checksum,
    };
    let received = server
        .staging
        .join(format!(".incoming-{}.pack", receipt.receipt_id));
    if std::fs::create_dir_all(&server.staging)
        .and_then(|()| std::fs::write(&received, &validated.pack))
        .is_err()
    {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    match object_plane.stage_delta(&server.staging, receipt.clone(), &received) {
        Ok(_) => Json(receipt).into_response(),
        Err(_) => StatusCode::CONFLICT.into_response(),
    }
}

// ── A node on two machines ─────────────────────────────────────────────────

fn agent_snapshot() -> AgentSnapshot {
    AgentSnapshot {
        edited_keys: Default::default(),
        id: "agent-1".to_string(),
        name: "Builder".to_string(),
        description: String::new(),
        prompt: String::new(),
        models: Vec::new(),
        selection: None,
        provider_account: None,
        model: None,
        skills: None,
        // Unconfined, so these tests observe the scratch rather than OS policy:
        // their commands hand marker files to the test through its own temp
        // directory, which no fence grants. An absent fence is the default `ask`,
        // which confines.
        fence: Some(Fence::Allow),
        sandbox: None,
        on_escape: None,
        resolved_backend: None,
        extras: None,
        seed_budget_tokens: None,
        seed_eras: None,
    }
}

/// An issue node (`cairn://p/nsc/1/1/builder`) with a live run, on a branch
/// provisioned the way production provisions one.
pub(crate) struct Node {
    pub(crate) machines: TwoMachines,
    pub(crate) cwd: String,
}

pub(crate) async fn node() -> Node {
    node_with(None).await
}

async fn node_with(config: Option<&str>) -> Node {
    let machines = two_machines_with(config).await;
    let mut agents = HashMap::new();
    agents.insert("agent-1".to_string(), agent_snapshot());
    let snapshot = ExecutionSnapshot::new(
        RecipeSnapshot {
            id: "recipe-nsc".to_string(),
            name: "Node scratch".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: Vec::new(),
            edges: Vec::new(),
        },
        agents,
        HashMap::new(),
        TriggerContext {
            issue_id: Some("issue-1".to_string()),
            project_id: machines.project_id.clone(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    )
    .to_json()
    .unwrap();
    let project = machines.project_id.as_str();
    machines
        .db
        .execute(
            "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
             VALUES ('issue-1', ?1, 1, 'Node scratch', 'active', 'none', 1, 1)",
            params![project],
        )
        .await
        .unwrap();
    machines
        .db
        .execute(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, triggered_by)
             VALUES ('exec-1', 'recipe-nsc', 'issue-1', ?1, 'running', 1, 1, ?2, 'manual')",
            params![project, snapshot.as_str()],
        )
        .await
        .unwrap();
    machines
        .db
        .execute(
            "INSERT INTO jobs(id, execution_id, agent_config_id, issue_id, project_id, node_name, status, current_session_id, uri_segment, branch, base_commit, created_at, updated_at)
             VALUES ('job-1', 'exec-1', 'agent-1', 'issue-1', ?1, 'builder', 'running', 'session-1', 'builder', ?2, ?3, 1, 1)",
            params![project, BRANCH, machines.base.as_str()],
        )
        .await
        .unwrap();
    seed_session(&machines.db, "1", "job-1", project).await;
    let residence = machines.temp.path().join("residence");
    common::provision_jj_workspace(
        &machines.temp.path().join("config"),
        &machines.repository,
        &residence,
        BRANCH,
    );
    Node {
        cwd: residence.display().to_string(),
        machines,
    }
}

/// A session, run (`r-<suffix>`) and turn for `job_id`.
async fn seed_session(db: &LocalDb, suffix: &str, job_id: &str, project_id: &str) {
    db.execute_script(format!(
        "INSERT INTO sessions(id, job_id, status, created_at, updated_at)
           VALUES ('session-{suffix}', '{job_id}', 'active', 1, 1);
         INSERT INTO runs(id, project_id, issue_id, job_id, status, session_id, created_at, updated_at, start_mode)
           VALUES ('r-{suffix}', '{project_id}', 'issue-1', '{job_id}', 'live', 'session-{suffix}', 1, 1, 'resume');
         INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
           VALUES ('turn-{suffix}', 'session-{suffix}', 'r-{suffix}', '{job_id}', 1, 'running', 1, 1);
         UPDATE jobs SET current_turn_id = 'turn-{suffix}' WHERE id = '{job_id}';"
    ))
    .await
    .unwrap();
}

impl Node {
    pub(crate) fn orch(&self) -> &Orchestrator {
        &self.machines.orch
    }

    /// A sub-agent task of the builder: its own job, run, and session, sharing
    /// the node's branch and therefore its scratch. Returns its run id.
    async fn add_task(&self, name: &str) -> String {
        let project = self.machines.project_id.as_str();
        self.machines
            .db
            .execute_script(format!(
                "INSERT INTO jobs(id, execution_id, agent_config_id, issue_id, project_id, parent_job_id, node_name, status, current_session_id, uri_segment, branch, base_commit, created_at, updated_at)
                 SELECT 'job-{name}', execution_id, agent_config_id, issue_id, project_id, 'job-1', '{name}', 'running', 'session-{name}', '{name}', branch, base_commit, 1, 1
                 FROM jobs WHERE id = 'job-1';"
            ))
            .await
            .unwrap();
        seed_session(&self.machines.db, name, &format!("job-{name}"), project).await;
        format!("r-{name}")
    }

    pub(crate) async fn run(&self, run_id: &str, payload: Value) -> String {
        let result = handle_run(
            self.orch(),
            &McpCallbackRequest {
                answer_bound_ms: None,
                thread_id: None,
                cwd: self.cwd.clone(),
                run_id: Some(run_id.to_string()),
                tool: "run".to_string(),
                payload,
                tool_use_id: Some(format!("toolu-{}", uuid::Uuid::new_v4().simple())),
                origin: None,
            },
        )
        .await;
        serde_json::from_str::<Value>(&result).unwrap()["text"]
            .as_str()
            .unwrap()
            .to_string()
    }

    /// One shell item, on `machine` when one is named.
    pub(crate) async fn shell(&self, run_id: &str, machine: Option<&str>, command: &str) -> String {
        let mut payload = json!({ "commands": [{ "command": command }] });
        if let Some(machine) = machine {
            payload["executor"] = json!({ "name": machine });
        }
        self.run(run_id, payload).await
    }

    pub(crate) async fn drain(&self, machine: &str, drained: bool) {
        cairn_core::internal::fleet::management::mutate_fleet(self.orch(), |config| {
            if drained {
                config.drains.impose_thread(
                    machine,
                    OWNER,
                    &cairn_common::identity::PrincipalRef::Agent {
                        node: OWNER.into(),
                        run_id: Some(OWNER_RUN.into()),
                    },
                    "scratch acceptance fixture",
                    &[],
                    1,
                )
            } else {
                config.drains.clear_thread(machine, OWNER)
            }
        })
        .unwrap();
    }

    /// A terminal of the job behind `run_id`, whose node is `node_uri`, on
    /// `machine` when one is named.
    pub(crate) async fn start_terminal_of(
        &self,
        run_id: &str,
        node_uri: &str,
        slug: &str,
        machine: Option<&str>,
        script: &str,
    ) -> String {
        assert!(!script.contains('\''), "terminal scripts are single-quoted");
        let mut create = json!({ "command": format!("sh -c '{script}'"), "wake": "exit" });
        if let Some(machine) = machine {
            create["executor"] = json!({ "name": machine });
        }
        let reply = handle_write(
            self.orch(),
            &McpCallbackRequest {
                answer_bound_ms: None,
                thread_id: None,
                cwd: String::new(),
                run_id: Some(run_id.to_string()),
                tool: "write".to_string(),
                payload: json!({ "changes": [{
                    "target": format!("{node_uri}/terminal/{slug}"),
                    "mode": "create",
                    "payload": create
                }]}),
                tool_use_id: None,
                origin: None,
            },
        )
        .await;
        // A create that did not start fails here, by its own reply, rather than
        // later as a holder that is missing or a file that never appears.
        assert!(
            reply.contains("Started terminal"),
            "the terminal did not start: {reply}"
        );
        reply
    }

    /// Attach the runner's own machine, named `local`, beside the node's two.
    /// It is what a job with no route is guessed to found its home on.
    pub(crate) async fn attach_colocated(&self) {
        let orch = self.orch().clone();
        cairn_exec::blocking::offload(move || common::attach_test_executor(&orch)).await;
    }

    /// The placement record of `job`'s fresh home acquisition: what the handler
    /// actually asked for, read from the same record an operator reads.
    fn home_acquisition_of(&self, job: &str) -> cairn_common::executor_protocol::PlacementDecision {
        let request_id = format!("residency-acquire:job:{job}");
        self.orch()
            .fleet
            .inspect_executors(common::unix_time_ms())
            .into_iter()
            .flat_map(|executor| executor.recent_placements)
            .find(|decision| decision.request_id == request_id)
            .unwrap_or_else(|| panic!("{job} acquired no fresh home"))
    }
}

/// Whether a file called `name` lies anywhere beneath `root`, symlinks not
/// followed: how the test sees a mark a fenced command could leave only in its
/// own scratch.
fn holds_file_named(root: &Path, name: &str) -> bool {
    let Ok(entries) = std::fs::read_dir(root) else {
        return false;
    };
    entries.flatten().any(|entry| {
        let Ok(kind) = entry.file_type() else {
            return false;
        };
        (kind.is_file() && entry.file_name() == name)
            || (kind.is_dir() && holds_file_named(&entry.path(), name))
    })
}

/// Wait for `done`, which watches effects a background teardown produces.
pub(crate) async fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    for _ in 0..200 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for {what}");
}

/// The guess half (tenet 1395): a batch a holder's affinity sends to the
/// runner's machine founds its home under nothing, because a guess is not a
/// declaration, while the batch itself still goes where the guess said.
#[tokio::test(flavor = "multi_thread")]
async fn a_scratch_affinity_guess_places_the_batch_and_never_selects_its_home() {
    // The held terminal and the batch both spawn wrapped in a Seatbelt profile,
    // which a process that cannot nest one sees refused at `sandbox_apply`.
    if common::skip_if_fenced(
        "a_scratch_affinity_guess_places_the_batch_and_never_selects_its_home",
    ) || cairn_sandbox::skip_without_nested_sandbox(
        "a_scratch_affinity_guess_places_the_batch_and_never_selects_its_home",
    ) {
        return;
    }
    let node = node().await;
    node.attach_colocated().await;
    let task = node.add_task("side").await;
    node.start_terminal_of(
        &task,
        &format!("{OWNER}/task/side"),
        "held",
        Some("local"),
        "sleep 120",
    )
    .await;

    // Capture the home acquisition too: the batch's eventual pin can hide
    // the room hold that originally sent its home elsewhere.
    let candidates = node.orch().fleet.capture_placement_candidates_for_test();
    let guessed = node.shell("r-1", None, "echo \"tmp=$TMPDIR\"").await;
    assert!(
        guessed.starts_with("Ran on **local**"),
        "placement candidates: {:#?}\n\n{guessed}",
        candidates.lock().unwrap()
    );
    assert_eq!(
        node.home_acquisition_of("job-1").selector,
        None,
        "the home was acquired under no selector"
    );
}

// ── Cancelling a batch around its publication ──────────────────────────────

/// One `run_batch_detached` row, as the branch's hold reads it.
#[derive(Debug)]
struct DetachedRow {
    request_id: String,
    state: String,
    verdict: Option<String>,
    commit_id: Option<String>,
}

async fn detached_rows(db: &LocalDb) -> Vec<DetachedRow> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT request_id, state, verdict, commit_id, reason FROM run_batch_detached ORDER BY created_ms, rowid",
                    (),
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(DetachedRow {
                    request_id: row.text(0)?,
                    state: row.text(1)?,
                    verdict: row.opt_text(2)?,
                    commit_id: row.opt_text(3)?,
                });
            }
            Ok(out)
        })
    })
    .await
    .unwrap()
}

/// The first detached row matching `ready`, waiting up to a minute for one.
async fn detached_row(
    node: &Node,
    what: &str,
    ready: impl Fn(&DetachedRow) -> bool,
) -> DetachedRow {
    for _ in 0..1_200 {
        if let Some(row) = detached_rows(&node.machines.db)
            .await
            .into_iter()
            .find(|row| ready(row))
        {
            return row;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "timed out waiting for {what}: {:?}",
        detached_rows(&node.machines.db).await
    );
}

/// Cancel a batch at its own address, as its node does.
async fn cancel_batch(node: &Node, request_id: &str) -> String {
    handle_write(
        node.orch(),
        &McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: String::new(),
            run_id: Some(OWNER_RUN.to_string()),
            tool: "write".to_string(),
            payload: json!({ "changes": [{
                "target": format!("{OWNER}/batches/{request_id}"),
                "mode": "patch",
                "payload": { "action": "cancel" }
            }]}),
            tool_use_id: None,
            origin: None,
        },
    )
    .await
}

/// A committing batch on [`MACHINE_A`] whose call is dropped once `reached`
/// says the batch got where the test wants it, so it runs on detached, as
/// the batch in cairn/7097's specimen did. Returns its detached row.
async fn detach_once<F: std::future::Future<Output = ()>>(
    node: &Arc<Node>,
    command: String,
    reached: F,
) -> DetachedRow {
    let mut call = cairn_common::task::spawn({
        let node = node.clone();
        async move {
            node.run(
                OWNER_RUN,
                json!({
                    "commands": [{ "command": command }],
                    "commit_msg": "cancellation acceptance",
                    "executor": { "name": MACHINE_A },
                }),
            )
            .await
        }
    });
    tokio::select! {
        biased;
        reply = &mut call => {
            panic!("the batch answered before reaching its cancellation point: {reply:?}");
        }
        () = reached => {}
    }
    assert!(
        !call.is_finished(),
        "the batch answered before it was cancelled"
    );
    call.abort();
    let _ = call.await;
    detached_row(node, "the dropped call's batch to detach", |row| {
        row.state == "running"
    })
    .await
}

/// A cancel stops a batch whose command is still running and never one whose
/// result is already on its way to the runner (cairn/7097).
///
/// Everything runs for real on an isolated machine: the command, the seal of
/// its tree into a delta, the managed-object upload over HTTP, the runner's
/// cancel at the batch's own address, and publication onto the node's branch.
/// The one seam is the runner's delta route in this suite's object server,
/// which holds an upload that has reached it ([`DeltaGate`]) and then judges it
/// by the authority that stands once the cancel has happened.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_stops_a_running_batch_but_not_one_already_uploading_its_result() {
    if common::skip_if_fenced(
        "a_cancel_stops_a_running_batch_but_not_one_already_uploading_its_result",
    ) || cairn_sandbox::skip_without_nested_sandbox(
        "a_cancel_stops_a_running_batch_but_not_one_already_uploading_its_result",
    ) {
        return;
    }
    let marks_home = tempfile::tempdir().unwrap();
    let marks = marks_home.path();
    // Setup commands are always fenced, and their one temp grant is the cell's
    // own scratch: the command announces itself there, and the test finds it
    // under the machine's home. The release file only has to be read.
    let setup_released = marks.join("setup-released");
    let setup_started = format!("cairn-setup-started-{}", std::process::id());
    let config = format!(
        "setupCommands:\n  - 'if test ! -f \"{0}\"; then touch \"$TMPDIR/{1}\"; sleep 600; fi'\n",
        setup_released.display(),
        setup_started,
    );
    let node = Arc::new(node_with(Some(&config)).await);

    // The setup gate holds only this first occupancy, so the same fixture
    // exercises cancellation before an item and during one, then publication.
    let item_started = marks.join("prepared-item-started");
    let machines = node.machines.temp.path().to_path_buf();
    let preparing = detach_once(&node, format!("touch {}", item_started.display()), async {
        eventually("the setup command to start", || {
            holds_file_named(&machines, &setup_started)
        })
        .await;
    })
    .await;
    let cancel_started = std::time::Instant::now();
    tokio::time::timeout(
        Duration::from_secs(20),
        cancel_batch(&node, &preparing.request_id),
    )
    .await
    .expect("cancellation must not wait out the setup command");
    let preparation_rows = detached_rows(&node.machines.db).await;
    let cancelled_preparation = preparation_rows
        .iter()
        .find(|row| row.request_id == preparing.request_id)
        .expect("the detached preparation retains its result");
    assert_eq!(cancelled_preparation.state, "settled");
    assert_eq!(
        cancelled_preparation.verdict.as_deref(),
        Some("it was cancelled")
    );
    assert_eq!(cancelled_preparation.commit_id, None);
    eprintln!(
        "setup cancellation settled and released its branch in {:?}",
        cancel_started.elapsed(),
    );
    assert!(
        !item_started.exists(),
        "a cancelled setup never launches its item"
    );
    assert!(
        preparation_rows
            .iter()
            .all(|row| row.state != "running" && row.state != "parked"),
        "preparation cancellation released the branch before answering",
    );
    std::fs::write(&setup_released, "").unwrap();

    // Mid-command: the cancel kills the command, and nothing it wrote is sealed
    // or uploaded.
    let started = marks.join("started");
    let running = detach_once(
        &node,
        format!(
            "printf partial > partial.txt && touch {} && sleep 600",
            started.display()
        ),
        async {
            for _ in 0..2_400 {
                if started.is_file() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            panic!("the command never started");
        },
    )
    .await;
    cancel_batch(&node, &running.request_id).await;
    let cancelled = detached_row(&node, "the cancelled batch to settle", |row| {
        row.request_id == running.request_id && row.state == "settled"
    })
    .await;
    assert_eq!(cancelled.commit_id, None, "{cancelled:?}");
    assert_eq!(
        node.machines.delta.arrived(),
        None,
        "a batch cancelled mid-command uploads nothing"
    );

    // Mid-upload: the cancel is recorded and the result lands anyway.
    node.machines.delta.close();
    let gate = node.machines.delta.clone();
    let uploading = detach_once(
        &node,
        "printf 'published\\n' > published.txt".to_string(),
        async move {
            gate.reached().await;
        },
    )
    .await;
    let upload = node.machines.delta.arrived().expect("the upload is held");
    assert_eq!(upload.request_id, uploading.request_id);
    cancel_batch(&node, &uploading.request_id).await;
    assert!(
        node.orch()
            .object_plane
            .authorizes(&upload, &node.machines.base),
        "a cancel after the upload began leaves its grant standing"
    );
    node.machines.delta.open();
    let landed = detached_row(&node, "the uploading batch to settle", |row| {
        row.request_id == uploading.request_id && row.state == "settled"
    })
    .await;
    let commit = landed
        .commit_id
        .clone()
        .unwrap_or_else(|| panic!("its commit stands: {landed:?}"));
    let repository = &node.machines.repository;
    assert_eq!(
        git(repository, &["rev-parse", &format!("refs/heads/{BRANCH}")]),
        commit
    );
    assert_eq!(
        git(repository, &["rev-parse", &format!("{commit}^")]),
        node.machines.base,
        "the cancelled batch published nothing before it"
    );
    assert_eq!(
        git(repository, &["show", &format!("{commit}:published.txt")]),
        "published"
    );
    assert!(
        git(repository, &["ls-tree", "--name-only", &commit])
            .lines()
            .all(|path| path != "partial.txt"),
        "nothing the killed command wrote was sealed"
    );
    assert!(
        detached_rows(&node.machines.db)
            .await
            .iter()
            .all(|row| row.state != "running" && row.state != "parked"),
        "settlement released the branch"
    );
}
