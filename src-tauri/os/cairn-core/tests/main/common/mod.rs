//! Shared integration test helpers.

#![allow(dead_code)]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use axum::extract::{DefaultBodyLimit, Path as UrlPath, State};
use axum::http::{header::AUTHORIZATION, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};

use cairn_common::executor_protocol::{
    CpuPressure, DeclineReason, ExecutorAdvertisement, ExecutorCapabilities, ExecutorIdentity,
    ExecutorMessage, MachineMemory, ObjectChannelCredential, OfferSummary, RelayAuthorization,
    RelayIdentity, ResidencyRuntimeConfig, EXECUTOR_HEARTBEAT_INTERVAL_MS,
};
use cairn_common::wire_vocabulary::{Measurement, MeasurementGap, ResidentRelayId};
use cairn_core::internal::db::DbState;
use cairn_core::internal::dispatch::{dispatch_tool, DispatchOutput};
use cairn_core::internal::jj;
use cairn_core::internal::mcp::handlers::issue_resources::handle_read_issue_resource;
use cairn_core::internal::mcp::handlers::write::handle_write;
use cairn_core::internal::mcp::types::{McpCallbackRequest, McpCallbackResponse};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::services::testing::TestServicesBuilder;
use cairn_core::internal::storage::{DbError, DbResult, LocalDb, RowExt, SearchIndex};
use cairn_db::turso::params;
use cairn_exec::blocking::offload;
use cairn_exec::{AdmissionLimits, ExecutorRuntime, Fleet as ExecutorPool};
use serde_json::{json, Value};
use tempfile::{tempdir, TempDir};
use tokio::sync::mpsc;

pub async fn migrated_db() -> (TempDir, LocalDb) {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("cairn.turso.db"))
        .await
        .unwrap();
    (temp, db)
}

/// The exact jj executable this host's integration suite should use, as a file
/// path the snapshot below can copy.
///
/// The resolution itself is `cairn_vcs::jj::testing::resolve_jj`, the one
/// definition every suite shares: the build-slot artifact first, then
/// `CAIRN_JJ_BIN`, then PATH, with Cairn's own jj shim unwrapped to the binary
/// it forwards to (a shim here would exec itself until timeout). That answer
/// may be a bare program name found on PATH, which is located to a path here.
fn jj_candidate() -> Option<PathBuf> {
    let bin = cairn_vcs::jj::testing::resolve_jj()?;
    let path = PathBuf::from(&bin);
    if path.components().count() > 1 {
        Some(path)
    } else {
        cairn_common::toolchain_path::locate_program(&bin)
    }
}

/// An immutable snapshot of the real jj executable, shared by every test
/// process of the run.
///
/// Whole-workspace checks can replace their shared sidecar while this integration
/// binary is running. Resolving that live path once per command creates a TOCTOU
/// race: `jj --version` succeeds, then `jj git init` fails because the path was
/// replaced between the two spawns. A snapshot makes the fixture's toolchain as
/// immutable as its repository and config.
///
/// nextest runs each test in its own process, so a per-process copy meant
/// copying (and deleting) the whole ~50 MB executable once per test. The
/// snapshot is instead published once per run into the seal's shared cache
/// (`test_seal::publish_shared`), keyed by the executable's `--version` and
/// the SHA-256 of its bytes, so two different binaries never share an entry.
/// No test deletes it: other processes may be running it, and the runner
/// removes it with the run's seal.
pub fn pinned_jj_bin() -> &'static Path {
    static PINNED: OnceLock<PathBuf> = OnceLock::new();
    PINNED
        .get_or_init(|| {
            use cairn_common::test_seal;
            use std::io::{Read, Write};

            let source = jj_candidate()
                .expect("jj must be provisioned in the build slot or available on PATH");
            let version = cairn_vcs::jj::testing::jj_version(&source.to_string_lossy());

            // Read through one open handle, so the bytes hashed are the bytes
            // published even if the directory entry is replaced meanwhile.
            let mut source_file =
                std::fs::File::open(&source).expect("open jj executable snapshot");
            let source_permissions = source_file
                .metadata()
                .expect("read jj executable metadata")
                .permissions();
            let mut bytes = Vec::new();
            source_file
                .read_to_end(&mut bytes)
                .expect("read jj executable");
            let key = test_seal::cache_key([version.as_bytes(), bytes.as_slice()]);
            let name = source.file_name().unwrap_or_default().to_owned();
            let entry = test_seal::publish_shared(
                &test_seal::shared_cache_root().join("cairn-test-pinned-jj"),
                &key,
                |staging| {
                    std::fs::create_dir(staging)?;
                    let mut pinned = std::fs::OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .open(staging.join(&name))?;
                    pinned.write_all(&bytes)?;
                    pinned.set_permissions(source_permissions)?;
                    // Closed before it is published, let alone executed: Linux
                    // refuses to exec a file any process holds open for
                    // writing (ETXTBSY, "Text file busy").
                    drop(pinned);
                    Ok(())
                },
            )
            .expect("publish the pinned jj executable");
            let bin = entry.join(&name);
            // Closing the handle is not enough: a thread that forked while it
            // was open gave its child a copy, which holds the file open for
            // writing until that child execs. The busy error ends when it does.
            let probe = loop {
                match Command::new(&bin).arg("--version").output() {
                    Err(error) if error.kind() == std::io::ErrorKind::ExecutableFileBusy => {
                        std::thread::sleep(std::time::Duration::from_millis(10));
                    }
                    result => break result.expect("run pinned jj executable"),
                }
            };
            assert!(probe.status.success(), "pinned jj --version must succeed");

            // Production paths exercised after fixture setup resolve jj again.
            // Every test thread observes the same OnceLock value, so this pins
            // those calls to the same immutable executable without per-test env
            // mutation.
            std::env::set_var("CAIRN_JJ_BIN", &bin);
            bin
        })
        .as_path()
}

/// A fixture orchestrator that owns every run in its database.
///
/// `boot_at(0)` is what makes that true: fixtures seed `runs` rows with epoch
/// timestamps, and the CAIRN-3287 ownership fence refuses tool calls for runs
/// that predate the host's boot. A test orchestrator boots at the epoch, so its
/// seeded runs are its own. Tests OF the fence build their own orchestrator with
/// an explicit `boot_at` (see `run_ownership_fence`).
pub fn orchestrator(temp: &TempDir, db: Arc<LocalDb>) -> Orchestrator {
    orchestrator_booted_at(temp, db, 0)
}

/// [`orchestrator`] with an explicit host boot time, for placing seeded runs on
/// either side of the ownership fence.
pub fn orchestrator_booted_at(temp: &TempDir, db: Arc<LocalDb>, boot_at: i64) -> Orchestrator {
    let search_index = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let db_state = Arc::new(DbState::new(db, search_index));
    let services = Arc::new(TestServicesBuilder::new().build());
    Orchestrator::builder(
        db_state,
        services,
        temp.path().join("config"),
        crate::resource_port(),
    )
    .boot_at(boot_at)
    .build()
}

/// Open fleet admission the way host startup does after building the
/// orchestrator (`fleet::initialization::start` in the transport runtime).
///
/// A fleet starts fail-closed until its authoritative settings load, and this
/// binary links cairn-core without `cfg(test)`, so a directly built fixture
/// orchestrator refuses every placement until this runs. It is opt-in rather
/// than part of [`orchestrator`] because the load commits the fleet block to
/// `settings.yaml`, which tests of settings writes must see untouched; call it
/// in fixtures that place work, after any settings the load should read.
pub fn load_fleet_settings(orch: &Orchestrator) {
    cairn_core::internal::fleet::initialization::load_authoritative(orch)
        .expect("load the fixture's authoritative fleet settings");
}

/// [`orchestrator`] wired to a permission-response broadcast the test holds, so
/// it can observe what an answer delivers to a waiting provider poll.
pub fn orchestrator_with_permission_responses(
    temp: &TempDir,
    db: Arc<LocalDb>,
) -> (
    Orchestrator,
    tokio::sync::broadcast::Sender<(String, String)>,
) {
    let search_index = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let db_state = Arc::new(DbState::new(db, search_index));
    let services = Arc::new(TestServicesBuilder::new().build());
    let responses = tokio::sync::broadcast::channel(16).0;
    let orch = Orchestrator::builder(
        db_state,
        services,
        temp.path().join("config"),
        crate::resource_port(),
    )
    .permission_responses(responses.clone())
    .build();
    (orch, responses)
}

/// The stdin of an in-memory agent process. The backend writes one
/// newline-terminated JSON message per wake, so the delivered prompts are the
/// lines of what accumulates here.
pub struct RecordingStdin(pub Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for RecordingStdin {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Register an in-memory process for `session_id` on `run_id` (owned by
/// `job-1`), so a resume takes the warm path instead of spawning a CLI. Returns
/// the log of prompts delivered to it.
pub fn register_recording_process(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
) -> Arc<std::sync::Mutex<Vec<u8>>> {
    register_recording_process_for_job(orch, run_id, session_id, "job-1")
}

/// [`register_recording_process`] for a run owned by `job_id`.
pub fn register_recording_process_for_job(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    job_id: &str,
) -> Arc<std::sync::Mutex<Vec<u8>>> {
    let delivered = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut processes = orch.process_state.processes.lock().unwrap();
    let handle = cairn_core::internal::agent_process::process::RunHandle::new(
        Arc::new(std::sync::Mutex::new(None)),
        Arc::new(std::sync::Mutex::new(Some(
            cairn_models::session::claude::ClaudeControl::boxed(Box::new(RecordingStdin(
                delivered.clone(),
            ))),
        ))),
        Some(session_id.to_string()),
        Some(job_id.to_string()),
    );
    processes.register(run_id.to_string(), handle);
    delivered
}

/// Stdin of a process whose pipe has closed: every write fails.
pub struct BrokenStdin;

impl std::io::Write for BrokenStdin {
    fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
        Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe))
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe))
    }
}

/// [`register_recording_process`] for a process whose stdin is broken, so a
/// warm launch starts its turn and then fails to deliver the prompt.
pub fn register_broken_process(orch: &Orchestrator, run_id: &str, session_id: &str) {
    let mut processes = orch.process_state.processes.lock().unwrap();
    let handle = cairn_core::internal::agent_process::process::RunHandle::new(
        Arc::new(std::sync::Mutex::new(None)),
        Arc::new(std::sync::Mutex::new(Some(
            cairn_models::session::claude::ClaudeControl::boxed(Box::new(BrokenStdin)),
        ))),
        Some(session_id.to_string()),
        Some("job-1".to_string()),
    );
    processes.register(run_id.to_string(), handle);
}

/// Attach the production executor runtime through the same advertised-message
/// facade used by enrolled WebSocket executors.
pub fn attached_executor_home(orch: &Orchestrator) -> PathBuf {
    orch.config_dir.clone()
}

pub fn attach_test_executor(orch: &Orchestrator) {
    attach_executor(
        orch,
        attached_executor_home(orch),
        None,
        true,
        "test-executor",
        Vec::new(),
        TestExecutorOptions::default(),
    );
}

/// A batch a scripted machine was granted, as it ran.
#[derive(Clone, Debug)]
pub struct ScriptedGrant {
    /// The batch's runner callback context, live until the hook returns.
    pub runner_context_id: String,
    /// Each item's stream id, in order.
    pub stream_ids: Vec<String>,
    /// Each item's program and arguments, space-joined, in order.
    pub commands: Vec<String>,
}

/// What a scripted machine does once a granted batch has run: given the
/// batch and the outcome the executor produced, return the outcome the
/// machine reports.
pub type AfterRun = Arc<
    dyn Fn(
            ScriptedGrant,
            cairn_common::executor_protocol::CellOutcome,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = cairn_common::executor_protocol::CellOutcome>
                    + Send,
            >,
        > + Send
        + Sync,
>;

/// [`attach_test_executor`] whose batches run with no OS confinement, so a
/// fenced batch can run from inside a Cairn worktree fence, and whose every
/// batch with a runner context passes through `after_run` before its result
/// is sent.
///
/// This is how a test raises what the executor raises mid-item without the
/// kernel refusing anything: the hook calls `Fleet::handle_runner_callback`
/// with the live context, exactly as `cairn-exec` does after a denied attempt,
/// and reports the item the way `cairn-exec` reports that callback's answer.
/// Offer, claim, grant, the run itself, context revocation and the result
/// frame are the production test machine's. It serves no lineage callback
/// socket, which a sealed temp path too long for a socket address cannot hold,
/// so its items cannot call back into the runner themselves.
pub fn attach_scripted_test_executor(orch: &Orchestrator, after_run: AfterRun) {
    attach_executor(
        orch,
        attached_executor_home(orch),
        None,
        true,
        "test-executor",
        Vec::new(),
        TestExecutorOptions {
            after_run: Some(after_run),
            ..TestExecutorOptions::default()
        },
    );
}

/// Attach an executor with room for only `concurrency_units` commands at once
/// and `max_queue_entries` waiting behind them, so a test can genuinely fill the
/// machine and watch what a batch with nowhere to run does about it.
pub fn attach_capacity_limited_test_executor(
    orch: &Orchestrator,
    memory_budget_bytes: u64,
    max_queue_entries: usize,
) {
    attach_executor(
        orch,
        attached_executor_home(orch),
        None,
        true,
        "test-executor",
        Vec::new(),
        TestExecutorOptions {
            admission: AdmissionLimits {
                memory_budget_bytes: Some(memory_budget_bytes),
                max_queue_entries,
                ..AdmissionLimits::default()
            },
            ..TestExecutorOptions::default()
        },
    );
}

/// Attach a production executor whose object cache and workspaces live under a
/// CAIRN_HOME that is physically separate from the runner. Managed-object tests
/// use this instead of sharing the runner's jj store, so an execution can only
/// obtain Git objects through the configured HTTP object channel.
pub fn attach_isolated_test_executor(
    orch: &Orchestrator,
    executor_home: PathBuf,
    object_base_url: String,
    project_id: String,
) {
    attach_isolated_test_executor_as(
        orch,
        "isolated-test-executor",
        executor_home,
        object_base_url,
        project_id,
    );
}

/// [`attach_isolated_test_executor`] under a caller-chosen identity, so one
/// orchestrator can hold several physically separate, non-colocated machines.
/// Each gets its own home, its own object-channel credential bound to its own
/// connection generation, and a public name equal to `executor_id`, so a
/// selector `{name: executor_id}` reaches it.
pub fn attach_isolated_test_executor_as(
    orch: &Orchestrator,
    executor_id: &'static str,
    executor_home: PathBuf,
    object_base_url: String,
    project_id: String,
) -> ExecutorPool {
    attach_executor(
        orch,
        executor_home,
        Some(object_base_url),
        false,
        executor_id,
        vec![project_id],
        TestExecutorOptions::default(),
    )
}

/// The identity an attached test machine advertises. The colocated executor
/// and the original isolated executor keep the names existing fixtures
/// expect; any other isolated machine is named by its own id.
fn test_executor_identity(executor_id: &str, colocated: bool) -> ExecutorIdentity {
    let (device_id, display_name) = match (colocated, executor_id) {
        (true, _) => ("test-device".to_owned(), "Test executor".to_owned()),
        (false, "isolated-test-executor") => (
            "isolated-test-device".to_owned(),
            "Isolated test executor".to_owned(),
        ),
        (false, id) => (format!("{id}-device"), id.to_owned()),
    };
    ExecutorIdentity {
        device_id,
        executor_id: executor_id.into(),
        display_name,
    }
}

fn test_executor_advertisement(
    executor_id: &str,
    colocated: bool,
    projects_served: &[String],
    pool: Option<&ExecutorPool>,
) -> ExecutorAdvertisement {
    ExecutorAdvertisement {
        identity: test_executor_identity(executor_id, colocated),
        capabilities: ExecutorCapabilities {
            os: std::env::consts::OS.into(),
            arch: std::env::consts::ARCH.into(),
            logical_cores: 1,
            concurrency_capacity: None,
            toolchains: Vec::new(),
            projects_served: projects_served.to_vec(),
            disk_budget_bytes: None,
            memory_budget_bytes: None,
            sandbox: None,
            toolchain_detection: None,
            build_prerequisites: None,
            containment: None,
            page_call_programs: None,
            github_credential: None,
            publish_isolation: None,
            machine_services: Vec::new(),
            credential_floor_service_residents: false,
            resident_output_end: false,
            terminal_command_hold: false,
            service_bounds: None,
            fence_unavailable: None,
        },
        current_load: 0,
        node_scratches: pool.map(ExecutorPool::node_scratches).unwrap_or_default(),
        observed_at_unix_ms: if pool.is_some() { unix_time_ms() } else { 0 },
        liveness_observed_at_unix_ms: None,
        facts_stale_refresh_blocked: None,
        last_refresh: None,
    }
}

/// Carry the machine's warm roots to the runner as a real link does: a change
/// frame whenever they moved since the inventory last sent.
fn publish_warm_roots(
    tracker: &cairn_exec::warm_roots::WarmRootTracker,
    pool: &ExecutorPool,
    deliver: impl FnOnce(ExecutorMessage),
) {
    tracker.publish_change(&Arc::new(pool.warm_roots()), |revision, change| {
        deliver(ExecutorMessage::WarmRootsChanged { revision, change })
    });
}

/// Answer an offer in the production link handler's order: claim first, then
/// bind the request identity. A decline therefore never leaves an identity
/// bound, and a claim whose identity is already live on this machine gives its
/// capacity back rather than keeping a ticket nothing will grant. Binding
/// failure is not answered by releasing the identity, because the live binding
/// belongs to whatever already holds it.
pub fn answer_offer(
    pool: &ExecutorPool,
    entry_id: String,
    summary: &OfferSummary,
) -> ExecutorMessage {
    match pool.try_claim(&entry_id, summary) {
        Ok(()) if pool.bind_request_identity(&summary.request_id) => {
            ExecutorMessage::Claim { entry_id }
        }
        Ok(()) => {
            pool.release_claim(&entry_id);
            cairn_exec::AdmissionRefusal::new(
                DeclineReason::Constraint,
                Some("this machine already holds that request identity".into()),
            )
            .into_decline(entry_id)
        }
        Err(refusal) => refusal.into_decline(entry_id),
    }
}

/// A claim the runner reports lost was never granted, so nothing is running:
/// give back the capacity it charged and the identity it bound, so the next
/// offer for the same request is answered from admission rather than declined
/// as already held.
pub fn forget_lost_claim(pool: &ExecutorPool, entry_id: &str) {
    if let Some(request_id) = pool.release_claim(entry_id) {
        pool.release_request_identity(&request_id);
    }
}

/// The per-batch MCP callback relay a real executor runs, so a test's child
/// processes can call back into the test's own host.
///
/// Production splits this across the link: the `cairn-exec` binary binds a
/// loopback `/api/mcp`, injects it into each item of a batch that carries a
/// runner callback context, and forwards whatever arrives bearing that context
/// as an `McpRelayRequest` frame; the runner's link handler authorizes the frame
/// against the executor session and the run (`Fleet::authorize_mcp_relay`) and
/// dispatches it. The test executor has no link to carry frames over, so this
/// does both halves in one place, with the same checks in the same order.
///
/// It serves resident processes the same way: a process the runner placed here
/// with a relay grant calls `/resident/<relay id>/api/mcp`, and the call is
/// authorized by the runner's own `authorize_resident_relay` before dispatch.
///
/// A batch with a context is composed by the executor binary's own
/// `configure_relay_environment`. Unlike a real executor it also rewrites
/// `CAIRN_CALLBACK_URL` on a batch with none. A colocated test executor's children inherit the
/// test process's environment, and a test run from an agent shell carries the
/// LIVE host's callback URL and secret there; without the rewrite, a child that
/// called the SDK or the CLI would act on that host.
///
/// Across a link gap it does what the executor's relay does: a batch's call
/// waits, for at most [`RELAY_GAP_WAIT_MS`], for a link that has re-announced
/// the batch ([`reannounce_link`]), and is otherwise refused with the
/// executor's 503 naming the gap.
#[derive(Clone)]
struct TestMcpRelay {
    url: String,
    origin: String,
    /// Each live batch context, with the request and attempt it serves.
    live_contexts: Arc<Mutex<HashMap<String, (String, String)>>>,
    /// When the link went down, or `None` while one is up and announced.
    link: Arc<tokio::sync::watch::Sender<Option<std::time::SystemTime>>>,
    residents: Arc<Mutex<HashMap<ResidentRelayId, RelayIdentity>>>,
    orch: Orchestrator,
    executor_id: &'static str,
    generation: Arc<AtomicU64>,
}

/// Revokes a batch's callback context on the executor side when the batch ends.
struct LiveContext {
    id: String,
    live_contexts: Arc<Mutex<HashMap<String, (String, String)>>>,
}

/// How long a test relay holds a batch's call through a link gap: the
/// executor's `RELAY_LINK_WAIT` unless a test shortens it.
pub static RELAY_GAP_WAIT_MS: AtomicU64 = AtomicU64::new(30_000);

impl Drop for LiveContext {
    fn drop(&mut self) {
        self.live_contexts.lock().unwrap().remove(&self.id);
    }
}

/// Ends a resident process's relay on the executor side when it exits.
struct LiveResident {
    relay_id: ResidentRelayId,
    residents: Arc<Mutex<HashMap<ResidentRelayId, RelayIdentity>>>,
}

impl Drop for LiveResident {
    fn drop(&mut self) {
        self.residents.lock().unwrap().remove(&self.relay_id);
    }
}

impl TestMcpRelay {
    fn start(
        orch: &Orchestrator,
        executor_id: &'static str,
        generation: Arc<AtomicU64>,
        lineage_socket: bool,
    ) -> Self {
        let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .expect("bind the test executor's callback relay");
        listener
            .set_nonblocking(true)
            .expect("make the callback relay non-blocking");
        let address = listener
            .local_addr()
            .expect("read the callback relay address");
        let relay = Self {
            url: format!("http://{address}/api/mcp"),
            origin: format!("http://{address}"),
            live_contexts: Arc::default(),
            link: Arc::new(tokio::sync::watch::Sender::new(None)),
            residents: Arc::default(),
            orch: orch.clone(),
            executor_id,
            generation,
        };
        let router = Router::new()
            .route("/api/mcp", post(relay_test_callback))
            .route(
                "/resident/{relay_id}/api/mcp",
                post(relay_test_resident_callback),
            )
            .layer(DefaultBodyLimit::max(
                cairn_common::paths::MCP_CALLBACK_MAX_BODY_BYTES,
            ))
            .with_state(relay.clone());
        let listener =
            tokio::net::TcpListener::from_std(listener).expect("serve the callback relay");
        cairn_common::task::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        #[cfg(unix)]
        if lineage_socket {
            callback_socket::serve(&relay);
        }
        #[cfg(not(unix))]
        let _ = lineage_socket;
        relay
    }

    /// Point every item of `batch` at this relay, and admit its callback
    /// context for as long as the returned guard lives.
    fn admit(
        &self,
        batch: Option<&mut cairn_common::executor_protocol::ProcessBatch>,
        request_id: &str,
        attempt_id: &str,
    ) -> Option<LiveContext> {
        let batch = batch?;
        let context = batch.runner_context_id.clone();
        match &context {
            // The executor binary's own composition: on Unix an item reaches
            // this relay's lineage socket and carries no capability; elsewhere
            // it carries its batch's context as one.
            Some(context) => {
                cairn_exec::callback_roots::configure_relay_environment(batch, &self.url, context)
            }
            None => {
                for item in &mut batch.items {
                    item.env.retain(|(name, _)| name != "CAIRN_CALLBACK_URL");
                    item.env
                        .push(("CAIRN_CALLBACK_URL".into(), self.url.clone()));
                }
            }
        }
        let id = context?;
        self.live_contexts
            .lock()
            .unwrap()
            .insert(id.clone(), (request_id.to_owned(), attempt_id.to_owned()));
        Some(LiveContext {
            id,
            live_contexts: self.live_contexts.clone(),
        })
    }

    /// Every relay this machine still serves, as its next link names them.
    fn announcement(&self) -> Vec<RelayIdentity> {
        let mut relays: Vec<RelayIdentity> =
            self.residents.lock().unwrap().values().cloned().collect();
        relays.extend(self.live_contexts.lock().unwrap().iter().map(
            |(runner_context_id, (request_id, attempt_id))| RelayIdentity::Batch {
                runner_context_id: runner_context_id.clone(),
                request_id: request_id.clone(),
                attempt_id: attempt_id.clone(),
            },
        ));
        relays
    }

    /// Wait, as the executor's relay does, for a link that has announced this
    /// machine's relays; past the bound, the executor's 503.
    // The error is the response the relay answers with, handed back whole.
    #[allow(clippy::result_large_err)]
    async fn await_announced_link(&self) -> Result<(), Response> {
        let bound = std::time::Duration::from_millis(RELAY_GAP_WAIT_MS.load(Ordering::Relaxed));
        let started = std::time::Instant::now();
        let mut link = self.link.subscribe();
        let announced = matches!(
            tokio::time::timeout(bound, link.wait_for(Option::is_none)).await,
            Ok(Ok(_))
        );
        if announced {
            return Ok(());
        }
        let since = (*self.link.borrow()).unwrap_or_else(std::time::SystemTime::now);
        let since = chrono::DateTime::<chrono::Utc>::from(since)
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        Err((
            StatusCode::SERVICE_UNAVAILABLE,
            format!(
                "relay detached by a link loss at {since}; the executor has not reattached within {}s; retry",
                started.elapsed().as_secs()
            ),
        )
            .into_response())
    }

    /// What the executor binary's relay does for a resident process: serve it
    /// a URL of its own for as long as it lives.
    fn register_resident(&self, identity: RelayIdentity) -> cairn_exec::ResidentRelayLease {
        let RelayIdentity::Resident { relay_id, .. } = &identity else {
            unreachable!("the runtime opens resident relays only")
        };
        let relay_id = relay_id.clone();
        let callback_url = format!("{}/resident/{}/api/mcp", self.origin, relay_id.as_str());
        self.residents
            .lock()
            .unwrap()
            .insert(relay_id.clone(), identity);
        cairn_exec::ResidentRelayLease {
            callback_url,
            registration: Box::new(LiveResident {
                relay_id,
                residents: self.residents.clone(),
            }),
        }
    }
}

/// The `Authorization` a call presented, if any.
fn presented_authorization(headers: &HeaderMap) -> Option<String> {
    headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

async fn relay_test_resident_callback(
    State(relay): State<TestMcpRelay>,
    UrlPath(relay_id): UrlPath<String>,
    headers: HeaderMap,
    Json(request): Json<McpCallbackRequest>,
) -> Response {
    answer_resident(
        &relay,
        ResidentRelayId(relay_id),
        presented_authorization(&headers),
        request,
    )
    .await
}

/// A resident process's call, on its relay URL or the lineage socket: judged
/// by the runner's own `authorize_resident_relay`, then dispatched.
async fn answer_resident(
    relay: &TestMcpRelay,
    relay_id: ResidentRelayId,
    authorization: Option<String>,
    mut request: McpCallbackRequest,
) -> Response {
    let Some(RelayIdentity::Resident {
        holder,
        process_key,
        process_generation,
        ..
    }) = relay.residents.lock().unwrap().get(&relay_id).cloned()
    else {
        return (
            StatusCode::GONE,
            "this resident relay is gone: the process exited or was restarted",
        )
            .into_response();
    };
    let Some(authorization) = authorization else {
        return (
            StatusCode::UNAUTHORIZED,
            "invalid or expired callback context",
        )
            .into_response();
    };
    let authorization = RelayAuthorization(authorization);
    let call = cairn_core::internal::fleet::resident_relay::ResidentRelayCall {
        relay_id: &relay_id,
        holder: &holder,
        process_key: &process_key,
        process_generation,
        authorization: &authorization,
    };
    if let Err(diagnostic) = cairn_core::internal::fleet::resident_relay::authorize_resident_relay(
        &relay.orch,
        relay.executor_id,
        relay.generation.load(Ordering::Acquire),
        &call,
        &mut request,
    ) {
        return (StatusCode::FORBIDDEN, diagnostic).into_response();
    }
    let DispatchOutput {
        content,
        reminders,
        refusal,
    } = dispatch_tool(&relay.orch, &request).await.into_inner();
    Json(McpCallbackResponse {
        result: content,
        artifact_uri: None,
        reminders,
        refusal,
    })
    .into_response()
}

async fn relay_test_callback(
    State(relay): State<TestMcpRelay>,
    headers: HeaderMap,
    Json(request): Json<McpCallbackRequest>,
) -> Response {
    let context = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .filter(|context| relay.live_contexts.lock().unwrap().contains_key(*context));
    let Some(context) = context else {
        return (
            StatusCode::UNAUTHORIZED,
            "invalid or expired callback context",
        )
            .into_response();
    };
    let context = context.to_owned();
    answer_batch(&relay, &context, request).await
}

/// A batch item's call under its live `context`, on the relay port or the
/// lineage socket: judged by the runner's `authorize_mcp_relay`, then
/// dispatched.
async fn answer_batch(
    relay: &TestMcpRelay,
    context: &str,
    request: McpCallbackRequest,
) -> Response {
    if let Err(down) = relay.await_announced_link().await {
        return down;
    }
    if let Err(diagnostic) = relay.orch.fleet.authorize_mcp_relay(
        relay.executor_id,
        relay.generation.load(Ordering::Acquire),
        context,
        &request,
    ) {
        return (StatusCode::FORBIDDEN, diagnostic).into_response();
    }
    let DispatchOutput {
        content,
        reminders,
        refusal,
    } = dispatch_tool(&relay.orch, &request).await.into_inner();
    Json(McpCallbackResponse {
        result: content,
        artifact_uri: None,
        reminders,
        refusal,
    })
    .into_response()
}

/// The lineage callback socket the in-process test executors serve, as the
/// executor binary serves its own (`serve_callback_socket` in
/// `cairn-exec-bin/src/main.rs`): a caller is attested to the batch item or
/// resident process it descends from, and answered by the relay that owns that
/// root, with no credential in its environment.
///
/// The executor's roots and its socket path are process-wide, so one socket
/// serves every test relay in this process, from a thread of its own that
/// outlives any one test's runtime.
#[cfg(unix)]
mod callback_socket {
    use super::*;
    use axum::extract::ConnectInfo;
    use cairn_exec::callback_roots::{self, CallbackRoot};

    static RELAYS: Mutex<Vec<TestMcpRelay>> = Mutex::new(Vec::new());
    static SERVED: OnceLock<PathBuf> = OnceLock::new();

    /// The process that connected, as the kernel reported it at accept.
    #[derive(Clone)]
    struct Peer(Arc<Result<cairn_common::lineage::Peer, String>>);

    impl
        axum::extract::connect_info::Connected<
            axum::serve::IncomingStream<'_, tokio::net::UnixListener>,
        > for Peer
    {
        fn connect_info(stream: axum::serve::IncomingStream<'_, tokio::net::UnixListener>) -> Self {
            use std::os::fd::AsFd as _;
            Self(Arc::new(
                cairn_common::lineage::Peer::of(stream.io().as_fd())
                    .map_err(|error| error.to_string()),
            ))
        }
    }

    /// Answer `relay`'s roots on this process's callback socket, binding it on
    /// first use.
    pub(super) fn serve(relay: &TestMcpRelay) {
        RELAYS.lock().unwrap().push(relay.clone());
        SERVED.get_or_init(|| {
            let dir = socket_dir();
            std::fs::create_dir_all(&dir).expect("create the test callback socket's directory");
            let path = dir.join(SOCKET_NAME);
            let listener =
                cairn_common::lineage::bind(&path).expect("bind the test callback socket");
            listener
                .set_nonblocking(true)
                .expect("make the test callback socket non-blocking");
            callback_roots::set_socket(path.clone());
            std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()
                    .expect("the test callback socket's runtime");
                runtime.block_on(async move {
                    let listener = tokio::net::UnixListener::from_std(listener)
                        .expect("adopt the test callback socket");
                    let router =
                        Router::new()
                            .route("/api/mcp", post(answer))
                            .layer(DefaultBodyLimit::max(
                                cairn_common::paths::MCP_CALLBACK_MAX_BODY_BYTES,
                            ));
                    let _ = axum::serve(
                        listener,
                        router.into_make_service_with_connect_info::<Peer>(),
                    )
                    .await;
                });
            });
            path
        });
    }

    const SOCKET_NAME: &str = "executor.sock";

    /// Under `sun_path`'s cap: 104 bytes on macOS and 108 on Linux, NUL included.
    const SOCKET_PATH_MAX: usize = 100;

    /// The short per-process directory under `/tmp`, named by pid so a later
    /// process can tell whose it is.
    pub(crate) const SHORT_DIR_PREFIX: &str = "cairn-test-cb-";

    /// Where this process binds its callback socket, removed when it exits.
    ///
    /// The sealed temp directory when the socket's path fits there, because a
    /// process killed before exit leaves it inside the seal root the runner
    /// deletes. A deeper temp directory (a bare `cargo test` seals itself one
    /// level down, and a macOS per-user temp directory starts long) falls back
    /// to a short directory under `/tmp`, which nothing else would ever remove:
    /// so each process sweeps the ones whose process is gone before adding its
    /// own. A shared tmpfs `/tmp` once filled its inode table with these.
    fn socket_dir() -> PathBuf {
        let pid = std::process::id();
        let sealed = std::env::temp_dir().join(format!("cb-{pid}"));
        let dir = if sealed.join(SOCKET_NAME).as_os_str().len() <= SOCKET_PATH_MAX {
            sealed
        } else {
            sweep_orphaned_short_dirs();
            PathBuf::from(format!("/tmp/{SHORT_DIR_PREFIX}{pid}"))
        };
        remove_at_exit(dir.clone());
        dir
    }

    /// Remove every short socket directory whose process no longer exists.
    fn sweep_orphaned_short_dirs() {
        let Ok(entries) = std::fs::read_dir("/tmp") else {
            return;
        };
        for entry in entries.flatten() {
            let pid = entry
                .file_name()
                .to_str()
                .and_then(|name| name.strip_prefix(SHORT_DIR_PREFIX))
                .and_then(|pid| pid.parse::<libc::pid_t>().ok());
            if pid.is_some_and(|pid| pid > 0 && !process_exists(pid)) {
                let _ = std::fs::remove_dir_all(entry.path());
            }
        }
    }

    /// EPERM means the process exists under another user; only ESRCH is gone.
    fn process_exists(pid: libc::pid_t) -> bool {
        // SAFETY: signal 0 delivers nothing; it only checks that `pid` exists.
        let delivered = unsafe { libc::kill(pid, 0) } == 0;
        delivered || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
    }

    /// Statics are never dropped, so the socket's directory goes at exit.
    fn remove_at_exit(dir: PathBuf) {
        static DIR: OnceLock<PathBuf> = OnceLock::new();
        extern "C" fn remove_dir() {
            if let Some(dir) = DIR.get() {
                let _ = std::fs::remove_dir_all(dir);
            }
        }
        if DIR.set(dir).is_ok() {
            // SAFETY: `remove_dir` is a plain `extern "C" fn()` that reads only a
            // `OnceLock` set before registration.
            unsafe {
                libc::atexit(remove_dir);
            }
        }
    }

    async fn answer(
        ConnectInfo(peer): ConnectInfo<Peer>,
        headers: HeaderMap,
        Json(request): Json<McpCallbackRequest>,
    ) -> Response {
        let attested = offload(move || match peer.0.as_ref() {
            Ok(peer) => callback_roots::roots()
                .attest(peer, cairn_common::lineage::DEFAULT_PENDING_WAIT)
                .map_err(|refusal| refusal.to_string()),
            Err(error) => Err(error.clone()),
        })
        .await;
        let root = match attested {
            Ok(root) => root,
            Err(refusal) => return (StatusCode::FORBIDDEN, refusal).into_response(),
        };
        let relays = RELAYS.lock().unwrap().clone();
        match root {
            CallbackRoot::Batch { runner_context_id } => {
                let Some(relay) = relays.into_iter().find(|relay| {
                    relay
                        .live_contexts
                        .lock()
                        .unwrap()
                        .contains_key(&runner_context_id)
                }) else {
                    return (
                        StatusCode::UNAUTHORIZED,
                        "invalid or expired callback context",
                    )
                        .into_response();
                };
                answer_batch(&relay, &runner_context_id, request).await
            }
            CallbackRoot::Resident {
                relay_id,
                authorization,
            } => {
                let Some(relay) = relays
                    .into_iter()
                    .find(|relay| relay.residents.lock().unwrap().contains_key(&relay_id))
                else {
                    return (
                        StatusCode::GONE,
                        "this resident relay is gone: the process exited or was restarted",
                    )
                        .into_response();
                };
                let authorization = presented_authorization(&headers).or(authorization);
                answer_resident(&relay, relay_id, authorization, request).await
            }
        }
    }
}

/// What a link bounce needs of one attached test machine.
struct TestLink {
    config_dir: PathBuf,
    executor_id: &'static str,
    colocated: bool,
    projects_served: Arc<Vec<String>>,
    tx: mpsc::UnboundedSender<ExecutorMessage>,
    generation: Arc<AtomicU64>,
    relay: TestMcpRelay,
    pool: ExecutorPool,
    warm_roots: Arc<cairn_exec::warm_roots::WarmRootTracker>,
}

/// Every attached test machine, by its runner's config directory and its id.
static TEST_LINKS: Mutex<Vec<TestLink>> = Mutex::new(Vec::new());

fn with_test_link<T>(
    orch: &Orchestrator,
    executor_id: &str,
    use_link: impl FnOnce(&TestLink) -> T,
) -> T {
    let links = TEST_LINKS.lock().unwrap();
    let link = links
        .iter()
        .rev()
        .find(|link| link.config_dir == orch.config_dir && link.executor_id == executor_id)
        .unwrap_or_else(|| panic!("no test machine {executor_id} is attached to this runner"));
    use_link(link)
}

/// Lose `executor_id`'s link and open its next one, as a peer reset and a
/// redial would: the runner sees the close (`relay_link_closed`, then the
/// disconnect) and a new attach at a new generation, which is returned. The
/// machine's work keeps running throughout. Its relays are not re-announced:
/// until [`reannounce_link`], a batch's call waits in the gap.
pub fn drop_link(orch: &Orchestrator, executor_id: &str) -> u64 {
    with_test_link(orch, executor_id, |link| {
        link.relay
            .link
            .send_replace(Some(std::time::SystemTime::now()));
        let old = link.generation.load(Ordering::Acquire);
        orch.fleet.relay_link_closed(executor_id, old);
        assert!(orch.fleet.disconnect_advertised_executor(executor_id, old));
        let hello = test_executor_advertisement(
            executor_id,
            link.colocated,
            &link.projects_served,
            Some(&link.pool),
        );
        let next = orch
            .fleet
            .attach_advertised_executor(
                cairn_core::internal::fleet::ExecutorHello {
                    warm_roots: link.warm_roots.whole(&Arc::new(link.pool.warm_roots())),
                    ..cairn_core::internal::fleet::ExecutorHello::current(hello)
                },
                link.tx.clone(),
                link.colocated,
            )
            .expect("re-attach the test executor");
        link.generation.store(next, Ordering::Release);
        publish_room_on_current_link(orch, &link.pool, link.executor_id, &link.generation);
        next
    })
}

/// Announce `pool`'s room on the link `generation` holds now, as a real
/// executor's session does from the moment it opens and on every material
/// change after: placement happens only against an announced room. The
/// publisher ends with that link, and the next link starts its own.
fn publish_room_on_current_link(
    orch: &Orchestrator,
    pool: &ExecutorPool,
    executor_id: &'static str,
    generation: &Arc<AtomicU64>,
) {
    let link = generation.load(Ordering::Acquire);
    let generation = generation.clone();
    let fleet = orch.fleet.clone();
    pool.spawn_room_publisher(move |seq, room| {
        if generation.load(Ordering::Acquire) != link {
            return false;
        }
        fleet.handle_executor_message(executor_id, link, ExecutorMessage::Room { seq, room });
        true
    });
}

/// The new link's first frame, as the executor sends it: every relay the
/// machine still serves, after which its waiting calls go through.
pub fn reannounce_link(orch: &Orchestrator, executor_id: &str) {
    with_test_link(orch, executor_id, |link| {
        let generation = link.generation.load(Ordering::Acquire);
        orch.fleet
            .reattach_relays(executor_id, generation, &link.relay.announcement());
        link.relay.link.send_replace(None);
    })
}

/// A machine whose readings are measured and unremarkable. Placement refuses a
/// non-colocated machine it cannot see (cpu, memory, volume), so an isolated
/// test machine reports these and publishes them on a short loop.
struct MeasuredTestMachine;

impl cairn_exec::machine::MachineProbe for MeasuredTestMachine {
    fn cpu(&self, now: u64) -> Measurement<CpuPressure> {
        Measurement::measured(
            now,
            CpuPressure {
                utilization: 0.05,
                user: 0.04,
                system: 0.01,
                logical_cores: 8,
                clusters: None,
            },
        )
    }
    fn memory(&self, now: u64) -> Measurement<MachineMemory> {
        Measurement::measured(
            now,
            MachineMemory {
                total_bytes: 64 << 30,
                available_bytes: 48 << 30,
            },
        )
    }
    fn process_resident_bytes(&self, now: u64) -> Measurement<u64> {
        Measurement::measured(now, 64 << 20)
    }
    fn process_physical_footprint_bytes(&self, now: u64) -> Measurement<u64> {
        Measurement::unavailable(now, MeasurementGap::UnsupportedPlatform)
    }
    fn process_virtual_bytes(&self, now: u64) -> Measurement<u64> {
        Measurement::measured(now, 1 << 30)
    }
    fn process_allocator(
        &self,
        now: u64,
    ) -> Measurement<cairn_common::executor_protocol::AllocatorState> {
        Measurement::unavailable(now, MeasurementGap::UnsupportedPlatform)
    }
    fn io_pressure(&self, now: u64) -> Measurement<cairn_common::executor_protocol::IoPressure> {
        Measurement::unavailable(now, MeasurementGap::UnsupportedPlatform)
    }
    fn memory_pressure(
        &self,
        now: u64,
    ) -> Measurement<cairn_common::executor_protocol::MemoryPressure> {
        Measurement::unavailable(now, MeasurementGap::UnsupportedPlatform)
    }
    fn gpus(&self, now: u64) -> Measurement<Vec<cairn_common::executor_protocol::GpuDevice>> {
        Measurement::unavailable(now, MeasurementGap::UnsupportedPlatform)
    }
    fn interconnects(
        &self,
        now: u64,
    ) -> Measurement<Vec<cairn_common::executor_protocol::Interconnect>> {
        Measurement::unavailable(now, MeasurementGap::UnsupportedPlatform)
    }
}

#[derive(Default)]
struct TestExecutorOptions {
    admission: AdmissionLimits,
    after_run: Option<AfterRun>,
}

fn attach_executor(
    orch: &Orchestrator,
    executor_home: PathBuf,
    object_base_url: Option<String>,
    colocated: bool,
    executor_id: &'static str,
    projects_served: Vec<String>,
    TestExecutorOptions {
        admission,
        after_run,
    }: TestExecutorOptions,
) -> ExecutorPool {
    let projects_served = Arc::new(projects_served);
    let core_pool = orch.fleet.clone();
    let snapshot_pool = core_pool.clone();
    let generation = Arc::new(AtomicU64::new(0));
    let snapshot_generation = generation.clone();
    let callback_pool = core_pool.clone();
    let callback_orch = orch.clone();
    let resident_event_pool = core_pool.clone();
    let resident_event_generation = generation.clone();
    let relay = TestMcpRelay::start(orch, executor_id, generation.clone(), after_run.is_none());
    let resident_relay = relay.clone();
    // The binary establishes its kernel lineage at startup; without it a
    // process the kernel withholds makes every cell's cleanup unknown. The
    // record write blocks, and this helper is called from async tests that
    // cannot await, so it runs on a thread outside the runtime.
    let established = std::thread::spawn(move || {
        ExecutorRuntime::new(executor_home).with_established_occupancy_lineage()
    })
    .join()
    .expect("establishing the executor's occupancy lineage");
    let runtime = established
        .with_resident_relay(move |identity| resident_relay.register_resident(identity))
        .with_snapshot_callback(move |_reason, snapshot, health| {
            snapshot_pool.handle_executor_message(
                executor_id,
                snapshot_generation.load(Ordering::Acquire),
                ExecutorMessage::SnapshotUpdated { snapshot, health },
            );
        })
        .with_runner_callback(move |callback| {
            let pool = callback_pool.clone();
            let orch = callback_orch.clone();
            Box::pin(async move { pool.handle_runner_callback(&orch, callback).await })
        })
        .with_resident_process_event_callback(move |event| {
            let pool = resident_event_pool.clone();
            let generation = resident_event_generation.clone();
            Box::pin(async move {
                pool.handle_executor_message(
                    executor_id,
                    generation.load(Ordering::Acquire),
                    ExecutorMessage::ResidentProcessEvent { event },
                );
            })
        });
    let runtime = if colocated {
        runtime
    } else {
        runtime.with_machine_probe(MeasuredTestMachine)
    };
    let executor_pool = ExecutorPool::new(runtime.with_admission_limits(admission));
    let (tx, mut rx) = mpsc::unbounded_channel();
    // Kept for a re-attach, so a bounced link's frames reach the same loop.
    let link_tx = tx.clone();
    // What the machine's home already holds is part of how it arrives: a
    // machine that was offline when a node closed is cleaned on attach.
    let mut hello = test_executor_advertisement(executor_id, colocated, &projects_served, None);
    hello.node_scratches = executor_pool.node_scratches();
    let warm_roots = Arc::new(cairn_exec::warm_roots::WarmRootTracker::default());
    let attached_generation = core_pool
        .attach_advertised_executor(
            cairn_core::internal::fleet::ExecutorHello {
                warm_roots: warm_roots.whole(&Arc::new(executor_pool.warm_roots())),
                ..cairn_core::internal::fleet::ExecutorHello::current(hello)
            },
            tx,
            colocated,
        )
        .expect("attach the test executor");
    generation.store(attached_generation, Ordering::Release);
    publish_room_on_current_link(orch, &executor_pool, executor_id, &generation);
    // Every frame below goes out on whichever link is current, as a real
    // executor's does, so a link bounced by [`drop_link`] carries on.
    TEST_LINKS.lock().unwrap().push(TestLink {
        config_dir: orch.config_dir.clone(),
        executor_id,
        colocated,
        projects_served: projects_served.clone(),
        tx: link_tx,
        generation: generation.clone(),
        relay: relay.clone(),
        pool: executor_pool.clone(),
        warm_roots: warm_roots.clone(),
    });
    // Beat as a real machine does, on the production interval and whatever it
    // is doing. Placement judges a link stale once nothing has crossed it for
    // `EXECUTOR_PROGRESS_FRESHNESS_MS`, and refuses untargeted work outright
    // when its only machine is stale. Without the beat, a test whose setup
    // between attach and its first placement outlasts that bound on a loaded
    // host is told no colocated executor exists.
    //
    // A beat replaces the runner's whole health record for the machine, so it
    // must carry what a refresh pass just measured, as a real executor's beat
    // does; a beat carrying an unrefreshed report erases the busy state a
    // full machine posted. A non-colocated machine is refreshed by its own
    // liveness loop below. The first beat is one interval after attach, as
    // the hello already carries the attach-time state.
    {
        let core_pool = core_pool.clone();
        let pool = executor_pool.clone();
        let projects_served = projects_served.clone();
        let warm_roots = warm_roots.clone();
        let generation = generation.clone();
        cairn_common::task::spawn(async move {
            let interval = std::time::Duration::from_millis(EXECUTOR_HEARTBEAT_INTERVAL_MS);
            let mut beat =
                tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
            beat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                beat.tick().await;
                if colocated {
                    pool.refresh_liveness().await;
                }
                pool.record_protocol_heartbeat();
                let current = generation.load(Ordering::Acquire);
                publish_warm_roots(&warm_roots, &pool, |message| {
                    core_pool.handle_executor_message(executor_id, current, message);
                });
                core_pool.handle_executor_message(
                    executor_id,
                    current,
                    ExecutorMessage::Heartbeat {
                        advertisement: test_executor_advertisement(
                            executor_id,
                            colocated,
                            &projects_served,
                            Some(&pool),
                        ),
                        health: pool.liveness().health.clone(),
                        last_update: None,
                        machine: None,
                    },
                );
            }
        });
    }
    // Every machine reaches the node scratch routes over an object channel, a
    // colocated one included, as in production. A machine given no object
    // server gets one that serves only those routes.
    let object_base_url = object_base_url.or_else(|| Some(serve_scratch_routes(orch)));
    // Issued after attaching, as the link issues it after `Ready`, so the
    // credential is bound to the generation this machine actually holds.
    let object_channel = object_base_url.map(|base_url| {
        let identity = test_executor_identity(executor_id, colocated);
        let (bearer_token, expires_at_unix_ms) = orch
            .object_plane
            .issue_credential(
                executor_id,
                &identity.device_id,
                "test-runner-device",
                attached_generation,
                unix_time_ms(),
            )
            .expect("the attached generation is the newest");
        ObjectChannelCredential {
            base_url,
            bearer_token,
            expires_at_unix_ms,
        }
    });
    executor_pool.configure_object_channel(
        object_channel,
        executor_id.to_owned(),
        attached_generation,
    );
    if !colocated {
        // Admission readings come from the independent sampler, not liveness.
        // Carry its frames over the same generation-bound path as a real link.
        executor_pool.spawn_cpu_pressure_sampler();
        let sample_pool = core_pool.clone();
        let sample_generation = generation.clone();
        executor_pool.spawn_machine_sample_publisher(move |sample| {
            sample_pool.handle_executor_message(
                executor_id,
                sample_generation.load(Ordering::Acquire),
                ExecutorMessage::MachineSampled { sample },
            );
            true
        });
        // What a real machine's liveness pass does on its own cadence: publish
        // fresh telemetry, so placement can see this machine at all.
        let pool = executor_pool.clone();
        cairn_common::task::spawn(async move {
            loop {
                pool.refresh_liveness().await;
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            }
        });
    }
    let handle = executor_pool.clone();

    // Each frame's synchronous pool work runs on the blocking pool, awaited in
    // arrival order, as the executor's link-control worker runs it. The pool's
    // blocking guard therefore sees here what it sees in production, and the
    // runner's half of each exchange stays on this task.
    let link_generation = generation.clone();
    cairn_common::task::spawn(async move {
        let current = move || link_generation.load(Ordering::Acquire);
        while let Some(message) = rx.recv().await {
            match message {
                // Answer the offer the way a real machine does: from admission,
                // before the next frame is read. Every integration test
                // therefore exercises the whole offer -> claim -> grant path
                // rather than a dispatch that skips it.
                ExecutorMessage::Offer { entry_id, summary } => {
                    let pool = executor_pool.clone();
                    let answer = offload(move || answer_offer(&pool, entry_id, &summary)).await;
                    core_pool.handle_executor_message(executor_id, current(), answer);
                }
                ExecutorMessage::Lost { entry_id } => {
                    let pool = executor_pool.clone();
                    offload(move || forget_lost_claim(&pool, &entry_id)).await;
                }
                ExecutorMessage::Granted {
                    entry_id,
                    config,
                    request,
                    mut batch,
                    object_routes: _,
                } => {
                    let pool = executor_pool.clone();
                    let reservation = request.resource_reservation.clone();
                    offload(move || {
                        pool.configure(config);
                        pool.consume_claim(&entry_id, &reservation);
                    })
                    .await;
                    let executor_pool = executor_pool.clone();
                    let core_pool = core_pool.clone();
                    let projects_served = projects_served.clone();
                    let relay = relay.clone();
                    let warm_roots = warm_roots.clone();
                    let current = current.clone();
                    let after_run = after_run.clone();
                    cairn_common::task::spawn(async move {
                        let request_id = request.request_id.clone();
                        let attempt_id = request.attempt_id.clone();
                        if after_run.is_some() {
                            if let Some(batch) = batch.as_mut() {
                                batch.sandbox_mode = Default::default();
                                batch.containment = None;
                                for item in &mut batch.items {
                                    item.sandbox_mode = None;
                                }
                            }
                        }
                        let grant = batch.as_ref().and_then(|batch| {
                            Some(ScriptedGrant {
                                runner_context_id: batch.runner_context_id.clone()?,
                                stream_ids: batch
                                    .items
                                    .iter()
                                    .map(|item| item.stream_id.clone())
                                    .collect(),
                                commands: batch
                                    .items
                                    .iter()
                                    .map(|item| {
                                        std::iter::once(item.program.as_str())
                                            .chain(item.args.iter().map(String::as_str))
                                            .collect::<Vec<_>>()
                                            .join(" ")
                                    })
                                    .collect(),
                            })
                        });
                        let context = relay.admit(batch.as_mut(), &request_id, &attempt_id);
                        let mut outcome = executor_pool.run_granted(request, batch).await;
                        if let (Some(after_run), Some(grant)) = (after_run, grant) {
                            outcome = after_run(grant, outcome).await;
                        }
                        drop(context);
                        // The link handler revokes a batch's callback contexts
                        // when its result arrives, before applying the result.
                        core_pool.settle_runner_contexts_for_request(&request_id, &attempt_id);
                        core_pool.handle_executor_message(
                            executor_id,
                            current(),
                            ExecutorMessage::Result {
                                request_id,
                                attempt_id,
                                outcome,
                            },
                        );
                        publish_warm_roots(&warm_roots, &executor_pool, |message| {
                            core_pool.handle_executor_message(executor_id, current(), message);
                        });
                        core_pool.handle_executor_message(
                            executor_id,
                            current(),
                            ExecutorMessage::AdvertisementUpdated {
                                advertisement: test_executor_advertisement(
                                    executor_id,
                                    colocated,
                                    &projects_served,
                                    Some(&executor_pool),
                                ),
                            },
                        );
                    });
                }
                ExecutorMessage::Cancel { request_id, .. } => {
                    let pool = executor_pool.clone();
                    offload(move || pool.cancel_request(&request_id)).await;
                }
                ExecutorMessage::CancelJob { job_id } => {
                    let pool = executor_pool.clone();
                    offload(move || pool.cancel_job_requests(&job_id)).await;
                }
                ExecutorMessage::DeleteNodeScratch { scratch_id } => {
                    let pool = executor_pool.clone();
                    let core_pool = core_pool.clone();
                    let current = current.clone();
                    cairn_common::task::spawn(async move {
                        if pool.delete_node_scratch(&scratch_id).await.is_ok() {
                            core_pool.handle_executor_message(
                                executor_id,
                                current(),
                                ExecutorMessage::NodeScratchDeleted { scratch_id },
                            );
                        }
                    });
                }
                ExecutorMessage::ResidencyRequest {
                    correlation_id,
                    config,
                    operation,
                    granted_entry_id,
                    object_routes: _,
                } => {
                    if let ResidencyRuntimeConfig::Install(config) = config {
                        let pool = executor_pool.clone();
                        offload(move || pool.configure(config)).await;
                    }
                    let executor_pool = executor_pool.clone();
                    let core_pool = core_pool.clone();
                    let current = current.clone();
                    cairn_common::task::spawn(async move {
                        let result = executor_pool
                            .operate_residency(operation, granted_entry_id)
                            .await;
                        core_pool.handle_executor_message(
                            executor_id,
                            current(),
                            ExecutorMessage::ResidencyResponse {
                                correlation_id,
                                result,
                            },
                        );
                    });
                }
                ExecutorMessage::SnapshotRequest { correlation_id } => {
                    let pool = executor_pool.clone();
                    let (snapshot, health) =
                        offload(move || (pool.snapshot(), pool.substrate_report())).await;
                    core_pool.handle_executor_message(
                        executor_id,
                        current(),
                        ExecutorMessage::SnapshotResponse {
                            correlation_id,
                            snapshot,
                            health,
                        },
                    );
                }
                ExecutorMessage::Shutdown { .. } => break,
                _ => {}
            }
        }
    });
    handle
}

/// Serve the production node scratch routes on loopback, at `<base>/scratch`,
/// and return the base.
pub fn serve_scratch_routes(orch: &Orchestrator) -> String {
    let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .expect("bind the scratch route server");
    listener
        .set_nonblocking(true)
        .expect("make the scratch route server non-blocking");
    let address = listener
        .local_addr()
        .expect("read the scratch server address");
    let router = scratch_routes(orch);
    let listener = tokio::net::TcpListener::from_std(listener).expect("serve scratch routes");
    cairn_common::task::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    format!("http://{address}")
}

/// The production node scratch routes, mounted where an executor asks for them
/// relative to its object-channel base.
pub fn scratch_routes(orch: &Orchestrator) -> Router {
    Router::new().nest_service(
        "/scratch",
        cairn_core::internal::node_scratch::plane::router(orch.clone()),
    )
}

pub fn unix_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub fn config_dir(temp: &TempDir) -> PathBuf {
    temp.path().join("config")
}

pub async fn resource_orchestrator_fixture() -> (TempDir, Arc<LocalDb>, Orchestrator) {
    let (temp, db) = migrated_db().await;
    let db = Arc::new(db);
    let orch = orchestrator(&temp, db.clone());
    (temp, db, orch)
}

pub async fn insert_project_with_repo(db: &LocalDb, key: &str, repo_path: &Path) -> String {
    let id = format!("project-{key}");
    let key = key.to_string();
    let repo = repo_path.to_string_lossy().to_string();
    let id_ret = id.clone();
    db.execute(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
         VALUES (?1, 'default', 'Test Project', ?2, ?3, 1, 1)",
        params![id.as_str(), key.as_str(), repo.as_str()],
    )
    .await
    .unwrap();
    id_ret
}

pub async fn project_resource_fixture(
    project_key: &str,
) -> (TempDir, Arc<LocalDb>, Orchestrator, PathBuf) {
    let (temp, db) = migrated_db().await;
    let db = Arc::new(db);
    let repo = temp.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    insert_project_with_repo(&db, project_key, &repo).await;
    let orch = orchestrator(&temp, db.clone());
    (temp, db, orch, repo)
}

fn library_operator() -> cairn_common::identity::PrincipalRef {
    cairn_common::identity::PrincipalRef::Machine {
        device_id: "test-desk".to_string(),
    }
}

/// Load the resolver's trust registry from the store, as the runner does when
/// a project is registered, so an untrusted project's layer carries its key.
pub async fn register_project_library(orch: &Orchestrator) {
    cairn_core::projects::library_trust::refresh(&orch.db, None)
        .await
        .unwrap();
}

/// The operator trusts the project's library definitions, as the trust control
/// at the top of Settings → Project does. Every definition takes effect at once.
pub async fn trust_project_library(orch: &Orchestrator, project_id: &str) {
    cairn_core::projects::library_trust::trust(
        &orch.db,
        &orch.config_dir,
        project_id,
        &library_operator(),
    )
    .await
    .unwrap();
}

/// The refusal a read of an untrusted project definition gives, which a write
/// that leaves one behind repeats after `Not in force: `.
pub fn untrusted_refusal(kind: &str, name: &str, project: &str, path: &str) -> String {
    format!(
        "{kind} `{name}` is defined only in project {project} ({path}), which has not been trusted on this install. The operator trusts it in {}.",
        cairn_core::config::library::TRUST_SETTINGS_PLACE
    )
}

pub async fn read_resource(orch: &Orchestrator, uri: impl AsRef<str>) -> String {
    read_resource_as_run(orch, uri, None).await
}

pub async fn read_resource_as_run(
    orch: &Orchestrator,
    uri: impl AsRef<str>,
    run_id: Option<&str>,
) -> String {
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: run_id.map(str::to_string),
        tool: "read_issue_resource".to_string(),
        payload: json!({ "uri": uri.as_ref() }),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    handle_read_issue_resource(orch, &request).await
}

pub async fn change_resource(orch: &Orchestrator, changes: Value) -> String {
    change_resource_as_run(orch, changes, None).await
}

pub async fn change_resource_as_run(
    orch: &Orchestrator,
    changes: Value,
    run_id: Option<&str>,
) -> String {
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: run_id.map(str::to_string),
        tool: "write".to_string(),
        payload: json!({ "changes": changes }),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    handle_write(orch, &request).await
}

pub async fn seed_authenticated_thread_run(
    db: &LocalDb,
    project_id: &str,
    thread_name: &str,
    run_id: &str,
) {
    let thread_id = format!("thread-{run_id}");
    let job_id = format!("job-{run_id}");
    db.execute(
        "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
         VALUES (?1, ?2, ?3, 'active', 'none', 1, 1)",
        params![thread_id.as_str(), project_id, thread_name],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO jobs(id, project_id, thread_id, node_name, status, uri_segment, created_at, updated_at)
         VALUES (?1, ?2, ?3, 'Thread', 'running', 'thread', 1, 1)",
        params![job_id.as_str(), project_id, thread_id.as_str()],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
         VALUES (?1, ?2, ?3, 'live', 1, 1)",
        params![run_id, project_id, job_id.as_str()],
    )
    .await
    .unwrap();
}

/// Queue a user `steer` follow-up for job `job-1`.
pub async fn enqueue_steer(db: &LocalDb, id: &str, content: &str) {
    db.execute(
        "INSERT INTO queued_messages(id, job_id, content, delivery, created_at)
         VALUES (?1, 'job-1', ?2, 'steer', 5)",
        params![id.to_string(), content.to_string()],
    )
    .await
    .unwrap();
}

/// Whether queued message `id` is still undelivered.
pub async fn pending(db: &LocalDb, id: &str) -> bool {
    db.query_one(
        "SELECT COUNT(*) FROM queued_messages WHERE id = ?1 AND delivered_at IS NULL",
        params![id.to_string()],
        |row| row.i64(0),
    )
    .await
    .unwrap()
        == 1
}

/// A `runs` row with no job behind it, for a fixture that dispatches tool calls
/// as `run_id`. Dispatch refuses a run whose row is absent as erased, whatever
/// the process registry holds, so registering a process is not enough.
pub async fn seed_bare_run(orch: &Orchestrator, run_id: &str) {
    orch.db
        .local
        .execute(
            "INSERT INTO runs(id, status, created_at, updated_at) VALUES (?1, 'live', 1, 1)",
            params![run_id],
        )
        .await
        .unwrap();
}

pub async fn test_orchestrator() -> (tempfile::TempDir, Orchestrator) {
    let temp = tempfile::tempdir().unwrap();
    let (_db_temp, db) = migrated_db().await;
    let orch = orchestrator(&temp, Arc::new(db));
    (temp, orch)
}

pub async fn query_i64(db: &LocalDb, sql: &'static str) -> DbResult<i64> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query(sql, ()).await?;
            let row = rows
                .next()
                .await?
                .ok_or_else(|| DbError::Row("missing integer row".to_string()))?;
            row.i64(0)
        })
    })
    .await
}

pub async fn scalar_text_by_id(db: &LocalDb, sql: &'static str, id: &str) -> Option<String> {
    let id = id.to_string();
    db.read(|conn| {
        let id = id.clone();
        Box::pin(async move {
            let mut rows = conn.query(sql, params![id.as_str()]).await?;
            rows.next().await?.map(|row| row.opt_text(0)).transpose()
        })
    })
    .await
    .unwrap()
    .flatten()
}

pub async fn scalar_i64_by_id(db: &LocalDb, sql: &'static str, id: &str) -> i64 {
    let id = id.to_string();
    db.read(|conn| {
        let id = id.clone();
        Box::pin(async move {
            let mut rows = conn.query(sql, params![id.as_str()]).await?;
            let row = rows.next().await?.expect("count row");
            row.i64(0)
        })
    })
    .await
    .unwrap()
}

pub async fn execute(db: &LocalDb, sql: &'static str) -> DbResult<()> {
    db.write(|conn| {
        Box::pin(async move {
            conn.execute(sql, ()).await?;
            Ok(())
        })
    })
    .await
}

pub async fn create_project(db: &LocalDb, key: &str) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let key = key.to_string();
    let now = chrono::Utc::now().timestamp();

    db.execute(
        "
        INSERT INTO projects (
            id, workspace_id, name, key, repo_path, created_at, updated_at
        )
        VALUES (?1, 'default', 'Test Project', ?2, '/tmp/test-repo', ?3, ?4)
        ",
        params![id.as_str(), key.as_str(), now, now],
    )
    .await
    .unwrap();

    id
}

pub async fn create_job(
    db: &LocalDb,
    parent_job_id: Option<&str>,
    task_index: Option<i64>,
) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let project_key = format!("JT{}", &id[..8]);
    let project_id = create_project(db, &project_key).await;
    let parent_job_id = parent_job_id.map(str::to_string);
    let task_index = task_index.unwrap_or(0);
    let now = chrono::Utc::now().timestamp();

    db.write(|conn| {
        let id = id.clone();
        let project_id = project_id.clone();
        let parent_job_id = parent_job_id.clone();
        Box::pin(async move {
            conn.execute(
                "
                INSERT INTO jobs (
                    id, project_id, status, parent_job_id, task_index, created_at, updated_at
                )
                VALUES (?1, ?2, 'running', ?3, ?4, ?5, ?6)
                ",
                params![
                    id.as_str(),
                    project_id.as_str(),
                    parent_job_id.as_deref(),
                    task_index,
                    now,
                    now
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();

    id
}

/// The jj binary for the test, or `None` once the calling test has been recorded
/// as a `jj-unavailable` skip (`cairn_vcs::jj::testing::skip_unless_jj`). The
/// guard behind every `let Some(bin) = common::jj_bin() else { return }`.
pub fn jj_bin() -> Option<String> {
    cairn_vcs::jj::testing::skip_unless_jj(resolve_jj(), record_skip)
}

/// The jj binary on this machine as a path, with no skip recorded, for a caller
/// that is not a skip guard. Resolved (and probed) by [`jj_candidate`].
pub fn resolve_jj() -> Option<String> {
    jj_candidate().map(|bin| bin.to_string_lossy().into_owned())
}

/// The git `HEAD` commit sha of `repo`, used to base a jj workspace on the
/// project repo's current tip.
pub fn head_sha(repo: &Path) -> String {
    let out = Command::new("git")
        .args(["rev-parse", "HEAD"])
        .current_dir(repo)
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[derive(Debug, Clone)]
pub struct ProvisionedJjWorkspace {
    pub project_repository: PathBuf,
    pub git_common_dir: PathBuf,
    pub store_dir: PathBuf,
    pub workspace: PathBuf,
}

fn canonical_git_common_dir(repository: &Path) -> PathBuf {
    let output = Command::new("git")
        .args(["rev-parse", "--git-common-dir"])
        .current_dir(repository)
        .output()
        .unwrap();
    assert!(output.status.success());
    let common = PathBuf::from(String::from_utf8_lossy(&output.stdout).trim());
    std::fs::canonicalize(if common.is_absolute() {
        common
    } else {
        repository.join(common)
    })
    .unwrap()
}

/// Provision a NON-COLOCATED `.jj` workspace at `ws` over a shared store backed
/// by `project_repo`, mirroring production worktree provisioning. The returned
/// identity makes the one runner Git backend/shared-store pair explicit to tests.
pub fn provision_jj_workspace(
    config_dir: &Path,
    project_repo: &Path,
    ws: &Path,
    branch: &str,
) -> ProvisionedJjWorkspace {
    assert!(project_repo.join(".git").exists());
    assert!(!project_repo.join(".jj").exists());
    // The base marker below names `main`. A project repo on any other branch
    // (an unnamed `git init` on a host whose init.defaultBranch is `master`)
    // hands the workspace a base its store has no bookmark for, and whatever
    // the caller then exercises against that base quietly does nothing.
    let project_branch = Command::new("git")
        .args(["symbolic-ref", "--short", "HEAD"])
        .current_dir(project_repo)
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&project_branch.stdout).trim(),
        "main",
        "provision_jj_workspace's project repo must be on `main`: `git init -b main`"
    );

    let jj = jj::environment_with_binary(pinned_jj_bin().to_string_lossy(), config_dir);
    let store = jj::project_store_dir(config_dir, project_repo);
    provision_jj_workspace_in(&jj, &store, project_repo, ws, branch);
    verify_provisioned_jj_workspace(config_dir, project_repo, ws)
}

/// The store and workspace steps of [`provision_jj_workspace`], at an explicit
/// store path, for a fixture template to build them once and copy them.
pub fn provision_jj_workspace_in(
    jj: &jj::JjEnv,
    store: &Path,
    project_repo: &Path,
    ws: &Path,
    branch: &str,
) {
    jj::ensure_project_store(jj, store, project_repo).unwrap();
    let base = head_sha(project_repo);
    jj::add_workspace(jj, store, ws, branch, &base, None).unwrap();
    jj::write_base_marker(ws, "main", &base).unwrap();
    jj::write_project_root_marker(ws, project_repo).unwrap();
}

/// What [`provision_jj_workspace`] guarantees about the workspace it returns,
/// checked for one provisioned any way (built or copied from a template).
pub fn verify_provisioned_jj_workspace(
    config_dir: &Path,
    project_repo: &Path,
    ws: &Path,
) -> ProvisionedJjWorkspace {
    let store = jj::project_store_dir(config_dir, project_repo);
    assert!(ws.join(".jj").exists());
    assert!(!ws.join(".git").exists());
    assert_eq!(store, jj::project_store_dir(config_dir, project_repo));
    let git_common_dir = canonical_git_common_dir(project_repo);
    let git_target = std::fs::read_to_string(store.join(".jj/repo/store/git_target")).unwrap();
    assert_eq!(
        std::fs::canonicalize(git_target.trim()).unwrap(),
        git_common_dir
    );

    ProvisionedJjWorkspace {
        project_repository: std::fs::canonicalize(project_repo).unwrap(),
        git_common_dir,
        store_dir: std::fs::canonicalize(store).unwrap(),
        workspace: std::fs::canonicalize(ws).unwrap(),
    }
}

/// True when this process carries the Cairn worktree fence's marker
/// (`CAIRN_SANDBOXED=1`, set on every fenced spawn), in which case a test that
/// needs an undisturbed subprocess or execution-cell lifecycle records a
/// declared skip instead of running.
///
/// This is a narrow last resort, not a resolution. The fence permits spawning a
/// child, binding loopback, and writing temp files, so a test doing only those
/// belongs in the ordinary lane; the remaining callers need a *nested* execution
/// cell, which CAIRN-3112 owns. Every skip recorded here must be declared in
/// `src-tauri/skip-manifest.toml` — `scripts/test-rust.ts` fails the run, and
/// therefore the `rust-full` verdict, on one that is not.
///
/// The marker is the ONLY trigger. An earlier version also inferred confinement
/// from the MCP run-tool envelope (`CAIRN_CALLBACK_URL` + `CAIRN_RUN_ID` +
/// `CAIRN_WORKTREE` all present), which is false in an agent terminal: it
/// silently skipped a whole cross-surface suite that, once run for real,
/// immediately failed on a genuine defect its green had hidden (CAIRN-3112). An
/// inference that costs coverage and buys none is deleted rather than deprecated.
pub fn skip_if_fenced(test: &str) -> bool {
    if std::env::var_os("CAIRN_SANDBOXED").is_none() {
        return false;
    }
    eprintln!("skipping {test}: cannot run nested inside a Cairn worktree fence");
    record_skip(test, "worktree-fence");
    true
}

pub use cairn_common::skip_ledger::record_skip;
