use cairn_common::executor_protocol::{
    CellCheckoutKind, CellResidency, OwnerDeathPolicy, PersistentCellLifecycle,
    PersistentCellState, RepositoryLocator, ResidencyAcquireRequest, ResidencyFence,
    ResidencyFootprint, ResidencyHolder, ResidencyPhase, ResidentProcess, ResidentProcessKind,
    ResidentProcessStatus, ResidentPtySize,
};
use cairn_core::internal::fleet::DrainProjectionFleetExt as _;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::{CapturingEmitter, TestServicesBuilder};
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
use cairn_db::turso::params;
use cairn_uri::CairnResource;
use std::sync::Arc;
use tempfile::tempdir;

use super::create::resource_slug;
use super::recovery::RestartPolicy;
use super::spawn::spawn_terminal_session;
use super::target::TerminalResourceTarget;

pub(crate) async fn spawn_job_terminal_for_test(
    orch: &Orchestrator,
    resource: CairnResource,
    job_id: &str,
    command: &str,
    fence: ResidencyFence,
) -> Result<String, String> {
    let target = TerminalResourceTarget {
        slug: resource_slug(&resource),
        job_id: Some(job_id.into()),
        project_id: "p".into(),
        run_id: None,
        cwd: "/cell".into(),
        branch: None,
        repo_path: "/tmp/p".into(),
        owner_ref: None,
        lease: Some(fence),
        selector: None,
        created_by_run_id: None,
        replaces: None,
        restart_policy: RestartPolicy::Auto,
    };
    spawn_terminal_session(
        orch,
        resource,
        target,
        command.into(),
        None,
        None,
        None,
        ResidentPtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .await
}

fn git(path: &std::path::Path, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .args(args)
        .current_dir(path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {} failed: {}",
        args.join(" "),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

pub(super) fn init_git_checkout(path: &std::path::Path) -> String {
    git(path, &["init", "-q", "-b", "main"]);
    git(path, &["config", "user.email", "test@cairn.local"]);
    git(path, &["config", "user.name", "Cairn Test"]);
    std::fs::write(path.join("README"), "fixture\n").unwrap();
    git(path, &["add", "README"]);
    git(path, &["commit", "-q", "-m", "fixture"]);
    git(path, &["rev-parse", "HEAD"])
}

struct SharedCapturingEmitter(Arc<CapturingEmitter>);

impl cairn_core_base::services::EventEmitter for SharedCapturingEmitter {
    fn emit(&self, event: &str, payload: serde_json::Value) -> Result<(), String> {
        self.0.emit(event, payload)
    }

    fn emit_empty(&self, event: &str) -> Result<(), String> {
        self.0.emit_empty(event)
    }
}

// WHY: finalize calls `block_on` internally and panics inside an ambient
// runtime, so each call builds and drops its own.
pub(super) fn block_on<T>(fut: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(fut)
}

pub(super) fn test_orchestrator(db: LocalDb) -> Orchestrator {
    let temp = tempdir().unwrap();
    let config_dir = temp.keep();
    let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search));
    let services = Arc::new(TestServicesBuilder::new().build());
    let orch = Orchestrator::builder(
        db_state,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(test_jj_binary_path())
    .build();
    // WHY: outside core's own unit tests the fleet starts closed until its
    // settings are published.
    orch.fleet
        .publish_drain_projection(&cairn_config::fleet::FleetConfig::default());
    orch
}

fn test_jj_binary_path() -> &'static str {
    struct PinnedJj {
        _temp: tempfile::TempDir,
        path: String,
    }

    static PINNED: std::sync::OnceLock<PinnedJj> = std::sync::OnceLock::new();
    &PINNED
        .get_or_init(|| {
            let source = test_jj_candidate().unwrap_or_else(|| {
                panic!(
                    "jj-backed terminal tests require a host sidecar, CAIRN_JJ_BIN, or jj on PATH; run `bun run fetch:jj` or install jj"
                )
            });
            let mut source_file =
                std::fs::File::open(&source).expect("open jj executable snapshot");
            let permissions = source_file
                .metadata()
                .expect("read jj executable metadata")
                .permissions();
            let temp = tempdir().expect("create pinned jj directory");
            let target = temp.path().join(source.file_name().unwrap_or_default());
            let mut target_file =
                std::fs::File::create(&target).expect("create pinned jj executable");
            std::io::copy(&mut source_file, &mut target_file)
                .expect("snapshot jj executable");
            std::fs::set_permissions(&target, permissions)
                .expect("preserve jj executable permissions");
            drop(target_file);
            let probe = std::process::Command::new(&target)
                .arg("--version")
                .output()
                .expect("run pinned jj executable");
            assert!(
                probe.status.success(),
                "pinned jj --version must succeed: {}",
                String::from_utf8_lossy(&probe.stderr)
            );
            PinnedJj {
                _temp: temp,
                path: target.to_string_lossy().into_owned(),
            }
        })
        .path
}

fn test_jj_candidate() -> Option<std::path::PathBuf> {
    let triple = match (std::env::consts::OS, std::env::consts::ARCH) {
        ("macos", "aarch64") => "aarch64-apple-darwin",
        ("macos", "x86_64") => "x86_64-apple-darwin",
        ("linux", "aarch64") => "aarch64-unknown-linux-gnu",
        ("linux", "x86_64") => "x86_64-unknown-linux-gnu",
        ("windows", "aarch64") => "aarch64-pc-windows-msvc",
        ("windows", "x86_64") => "x86_64-pc-windows-msvc",
        _ => return None,
    };
    let suffix = if cfg!(windows) { ".exe" } else { "" };
    let bundled = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../binaries")
        .join(format!("jj-{triple}{suffix}"));
    bundled.is_file().then_some(bundled).or_else(|| {
        std::env::var("CAIRN_JJ_BIN")
            .ok()
            .map(std::path::PathBuf::from)
            .filter(|path| path.is_file())
            .or_else(|| cairn_common::toolchain_path::locate_program("jj"))
    })
}

pub(super) fn test_orchestrator_with_emitter(db: LocalDb) -> (Orchestrator, Arc<CapturingEmitter>) {
    let temp = tempdir().unwrap();
    let config_dir = temp.keep();
    let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search));
    let emitter = Arc::new(CapturingEmitter::new());
    let services = Arc::new(
        TestServicesBuilder::new()
            .with_emitter(SharedCapturingEmitter(emitter.clone()))
            .build(),
    );
    let orch = Orchestrator::builder(
        db_state,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(test_jj_binary_path())
    .build();
    // WHY: outside core's own unit tests the fleet starts closed until its
    // settings are published.
    orch.fleet
        .publish_drain_projection(&cairn_config::fleet::FleetConfig::default());
    (orch, emitter)
}

pub(super) async fn seed(db: &LocalDb) {
    db.execute_script(
        "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','/tmp',1,1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',7,'I','active','active','none',1,1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES('e','rec','i','p','running',1,2);
            INSERT INTO jobs(id, project_id, issue_id, execution_id, uri_segment, status, created_at, updated_at) VALUES('j','p','i','e','builder','running',1,1);
            INSERT INTO jobs(id, project_id, issue_id, execution_id, parent_job_id, uri_segment, status, created_at, updated_at) VALUES('task-j','p','i','e','j','Explore','running',1,1);
            INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug) VALUES('t','j','s1','sleep 100','running',1,'run-1');
            INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug) VALUES('task-t','task-j','task-s1','sleep 100','running',1,'run-1');
            ",
    )
    .await
    .unwrap();
}

pub(super) async fn read_terminal(
    db: &LocalDb,
    session_id: &str,
) -> (String, Option<i32>, Option<String>) {
    let session_id = session_id.to_string();
    db.query_opt(
        "SELECT status, exit_code, output_tail FROM job_terminals WHERE session_id = ?1",
        params![session_id.as_str()],
        |row| {
            Ok((
                row.text(0)?,
                row.opt_i64(1)?.map(|v| v as i32),
                row.opt_text(2)?,
            ))
        },
    )
    .await
    .unwrap()
    .expect("terminal row present")
}

pub(super) fn node_uri() -> String {
    cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "run-1")
}

pub(super) fn test_terminal_target(slug: &str) -> (TerminalResourceTarget, ResidencyFence) {
    let fence = ResidencyFence {
        holder: ResidencyHolder::Job { job_id: "j".into() },
        incarnation_id: "incarnation".into(),
        cell_epoch: 7,
    };
    (
        TerminalResourceTarget {
            slug: slug.into(),
            job_id: Some("j".into()),
            project_id: "p".into(),
            run_id: None,
            cwd: "/cell".into(),
            branch: Some("branch".into()),
            repo_path: "/tmp".into(),
            owner_ref: None,
            lease: Some(fence.clone()),
            selector: None,
            created_by_run_id: None,
            replaces: None,
            restart_policy: RestartPolicy::Auto,
        },
        fence,
    )
}

pub(super) fn test_terminal_slot(fence: &ResidencyFence) -> PersistentCellState {
    let residency = CellResidency {
        dev_setup_memory_bytes: 0,
        shared_memory_acquisitions: Vec::new(),
        retirement: None,
        holder: fence.holder.clone(),
        repository: RepositoryLocator::ExistingCheckout {
            project_id: "p".into(),
            repository_id: "p".into(),
            absolute_path: "/tmp".into(),
        },
        owner_ref: None,
        selector: None,
        incarnation_id: fence.incarnation_id.clone(),
        current_base_commit: "base".into(),
        phase: ResidencyPhase::Active,
        last_heartbeat_unix_ms: 1,
        reclaim_deadline_unix_ms: 0,
        death_policy: OwnerDeathPolicy {
            heartbeat_timeout_ms: 60_000,
            reclaim_grace_ms: 60_000,
        },
        footprint: ResidencyFootprint {
            memory_bytes: 1,
            disk_growth_bytes: 1,
        },
        state_revision: 1,
        events: Vec::new(),
    };
    PersistentCellState {
        observed_head: None,
        size_bytes: 0,
        class_completions: Vec::new(),
        executor_id: String::new(),
        executor_display_name: None,
        project_id: "p".into(),
        cell_id: "cell".into(),
        path: "/cell".into(),
        workspace_name: "cell".into(),
        repository: "/tmp".into(),
        checkout_kind: CellCheckoutKind::ExistingCheckout,
        git_common_dir: None,
        authority_path: "/cell/.authority".into(),
        lifecycle: PersistentCellLifecycle::Active,
        cell_epoch: fence.cell_epoch,
        last_sealed_commit: Some("base".into()),
        last_distance: None,
        quarantine_reason: None,
        last_used_unix_ms: 1,
        last_affinity_key: None,
        preparation_fingerprint: None,
        residency: Some(residency),
        occupancy: cairn_common::executor_protocol::CellOccupancy {
            command: None,
            command_ownership: None,
            draining: None,
            processes: std::collections::BTreeMap::from([(
                "main".into(),
                ResidentProcess {
                    recorded_descendants: Vec::new(),
                    generation: 1,
                    kind: ResidentProcessKind::Terminal {
                        slug: "fast".into(),
                    },
                    spec: None,
                    status: ResidentProcessStatus::Starting,
                    reservation: None,
                    live_usage: None,
                    charge: None,
                },
            )]),
            clone_source: None,
        },
        seeded_from: None,
    }
}

pub(super) fn fence_from_cell(cell: &PersistentCellState) -> ResidencyFence {
    let residency = cell
        .residency
        .as_ref()
        .expect("terminal fixture cell is held by a residency");
    ResidencyFence {
        holder: residency.holder.clone(),
        incarnation_id: residency.incarnation_id.clone(),
        cell_epoch: cell.cell_epoch,
    }
}

pub(super) fn terminal_slot_for_request(
    request: &ResidencyAcquireRequest,
    path: &std::path::Path,
) -> PersistentCellState {
    let base = request.initial_base_commit.clone();
    let mut cell = test_terminal_slot(&ResidencyFence {
        holder: request.holder.clone(),
        incarnation_id: "incarnation".into(),
        cell_epoch: 7,
    });
    cell.path = path.to_string_lossy().into_owned();
    cell.repository = path.to_string_lossy().into_owned();
    cell.last_sealed_commit = Some(base.clone());
    if let Some(residency) = cell.residency.as_mut() {
        residency.repository = request.repository.clone();
        residency.owner_ref = request.owner_ref.clone();
        residency.current_base_commit = base;
    }
    cell
}

pub(super) async fn seed_managed_job_terminal_checkout(
    orch: &Orchestrator,
    checkout: &std::path::Path,
) {
    seed(&orch.db.local).await;
    init_git_checkout(checkout);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, checkout);
    cairn_core_base::jj::ensure_project_store(&jj, &store, checkout).unwrap();
    let cp = checkout.to_string_lossy().into_owned();
    orch.db
        .local
        .execute(
            "UPDATE projects SET repo_path = ?1 WHERE id = 'p'",
            params![cp.as_str()],
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute("UPDATE jobs SET branch = 'main' WHERE id = 'j'", ())
        .await
        .unwrap();
}

pub(super) fn node_terminal_resource(slug: &str) -> CairnResource {
    CairnResource::NodeTerminal {
        project: "p".into(),
        number: 7,
        exec_seq: 2,
        node_id: "builder".into(),
        slug: slug.into(),
    }
}

pub(super) async fn seed_live_turn(db: &LocalDb) {
    db.execute_script(
        "
            INSERT INTO sessions(id, job_id, status, created_at, updated_at) VALUES('sess-live','j','active',1,1);
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at, start_mode) VALUES('run-live','p','j','live','sess-live',1,1,'resume');
            INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at) VALUES('turn-live','sess-live','run-live','j',1,'running',1,1);
            UPDATE jobs SET current_session_id='sess-live', current_turn_id='turn-live' WHERE id='j';
            ",
    )
    .await
    .unwrap();
}

pub(super) const THREAD_TERMINAL_URI: &str = "cairn://p/p/t/thread-ux/terminal/origin-watch";

pub(super) async fn seed_live_thread(db: &LocalDb) -> String {
    db.execute_script(
        "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
             VALUES('t-ux', 'p', 'thread-ux', 'active', 'none', 2, 2);",
    )
    .await
    .unwrap();
    let job_id = cairn_core::threads::ensure_thread_session(db, "t-ux")
        .await
        .unwrap();
    db.execute(
        "INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at, start_mode)
             SELECT 'run-thread', 'p', id, 'live', current_session_id, 1, 1, 'resume' FROM jobs WHERE id = ?1",
        params![job_id.as_str()],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
             SELECT 'turn-thread', current_session_id, 'run-thread', id, 1, 'running', 1, 1 FROM jobs WHERE id = ?1",
        params![job_id.as_str()],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET current_turn_id = 'turn-thread' WHERE id = ?1",
        params![job_id.as_str()],
    )
    .await
    .unwrap();
    job_id
}

pub(super) async fn subscribe_terminal_exit(db: &LocalDb, job_id: &str, uri: &str) {
    let facts =
        vec![cairn_core::internal::orchestrator::wakes::FACT_KIND_TERMINAL_EXIT.to_string()];
    cairn_core::internal::orchestrator::wakes::subscribe_one_shot(
        db,
        job_id,
        "process",
        Some(uri),
        Some(&facts),
        "agent",
    )
    .await
    .unwrap();
}

pub(super) async fn exit_wake_armed(db: &LocalDb, job_id: &str, uri: &str) -> bool {
    cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(db, job_id)
        .await
        .unwrap()
        .iter()
        .any(|sub| sub.source_ref.as_deref() == Some(uri))
}

pub(super) async fn terminal_exit_wake_levels(db: &LocalDb, job_id: &str) -> Vec<String> {
    db.query_all(
        "SELECT r.wake FROM messages m
               JOIN message_recipients r ON r.message_id = m.id
              WHERE r.recipient_job_id = ?1 AND m.content LIKE '%[Terminal exit]%'
              ORDER BY m.created_at, m.rowid",
        params![job_id.to_string()],
        |row| row.text(0),
    )
    .await
    .unwrap()
}

pub(super) async fn terminal_exit_messages(db: &LocalDb, job_id: &str) -> Vec<String> {
    db.query_all(
        "SELECT m.content FROM messages m
               JOIN message_recipients r ON r.message_id = m.id
              WHERE r.recipient_job_id = ?1 AND m.content LIKE '%[Terminal exit]%'
              ORDER BY m.created_at, m.rowid",
        params![job_id.to_string()],
        |row| row.text(0),
    )
    .await
    .unwrap()
}
