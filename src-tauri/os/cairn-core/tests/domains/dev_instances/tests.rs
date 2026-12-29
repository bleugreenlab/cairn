use cairn_common::dev_instance_protocol::{
    DevInstanceLaunchEvent, DevInstanceLaunchFailure, DevInstanceLaunchRequest,
    DevInstanceReadiness,
};
use cairn_common::executor_protocol::{
    CellOwnerRef, OwnerDeathPolicy, RepositoryLocator, ResidencyAcquireRequest, ResidencyFootprint,
    ResidencyHolder, ResidentProcessEvent, ResidentProcessEventKind, ResidentProcessStatus,
};
use cairn_common::wire_vocabulary::CellPriority;
use cairn_core::internal::dev_instances::*;
use cairn_core::internal::fleet::HealthFleetExt as _;
use cairn_core::internal::fleet::ListenerFleetExt as _;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::services::RealGitClient;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_db::turso::params;
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use tokio::sync::mpsc;

#[test]
fn legacy_dev_runner_discovery_is_narrow_and_hold_aware() {
    let processes = parse_dev_runner_processes(
            " 12 Fri Aug  7 16:00:00 2026 /Users/a/.cairn-dev-target/branches/agent-cairn-1-builder-0/target/debug/cairn-runner run\n\
             13 Fri Aug  7 16:01:00 2026 /Users/a/.cairn-dev-target/branches/agent-cairn-2-builder-0/target/release/cairn-runner run\n\
             14 Fri Aug  7 16:02:00 2026 /repo/target/debug/cairn-runner run\n\
             15 Fri Aug  7 16:03:00 2026 /Users/a/.cairn-dev-target/branches/agent-cairn-3-builder-0/target/debug/cairn-runner serve\n",
        );
    assert_eq!(
        processes,
        vec![
            DevRunnerProcess {
                pid: 12,
                started_at: "Fri Aug 7 16:00:00 2026".into(),
                branch_key: "agent-cairn-1-builder-0".into(),
            },
            DevRunnerProcess {
                pid: 13,
                started_at: "Fri Aug 7 16:01:00 2026".into(),
                branch_key: "agent-cairn-2-builder-0".into(),
            }
        ]
    );

    let terminal = HashSet::from([
        "agent-cairn-1-builder-0".into(),
        "agent-cairn-2-builder-0".into(),
    ]);
    let protected = HashSet::from(["agent-cairn-2-builder-0".into()]);
    assert_eq!(
            orphan_dev_runner_candidates(processes, &terminal, &protected, 99),
            vec![DevRunnerProcess {
                pid: 12,
                started_at: "Fri Aug 7 16:00:00 2026".into(),
                branch_key: "agent-cairn-1-builder-0".into(),
            }],
            "a live residency or non-terminal job protects its branch even when another replica calls it terminal"
        );
}

fn cell_state(
    project_id: &str,
    path: &str,
    holder: Option<ResidencyHolder>,
) -> cairn_common::executor_protocol::PersistentCellState {
    use cairn_common::executor_protocol::{
        CellOccupancy, GitObjectFormat, OwnerDeathPolicy, PersistentCellLifecycle,
        PersistentCellState, ResidencyPhase,
    };
    PersistentCellState {
        observed_head: None,
        size_bytes: 0,
        class_completions: Vec::new(),
        executor_id: "executor-a".into(),
        executor_display_name: None,
        project_id: project_id.into(),
        cell_id: "cell".into(),
        path: path.into(),
        workspace_name: "workspace".into(),
        repository: "/repo".into(),
        checkout_kind: Default::default(),
        git_common_dir: None,
        authority_path: "/authority".into(),
        lifecycle: PersistentCellLifecycle::Active,
        cell_epoch: 1,
        last_sealed_commit: None,
        last_distance: None,
        quarantine_reason: None,
        last_used_unix_ms: 0,
        last_affinity_key: None,
        preparation_fingerprint: None,
        residency: holder.map(|holder| cairn_common::executor_protocol::CellResidency {
            dev_setup_memory_bytes: 0,
            shared_memory_acquisitions: Vec::new(),
            retirement: None,
            holder,
            repository: RepositoryLocator::ManagedObjects {
                project_id: project_id.into(),
                repository_id: "repository".into(),
                object_format: GitObjectFormat::Sha1,
            },
            owner_ref: None,
            selector: None,
            incarnation_id: "incarnation".into(),
            current_base_commit: "commit".into(),
            phase: ResidencyPhase::Active,
            last_heartbeat_unix_ms: 0,
            reclaim_deadline_unix_ms: 0,
            death_policy: OwnerDeathPolicy {
                heartbeat_timeout_ms: 30_000,
                reclaim_grace_ms: 10_000,
            },
            footprint: ResidencyFootprint {
                memory_bytes: 0,
                disk_growth_bytes: 0,
            },
            state_revision: 1,
            events: Vec::new(),
        }),
        occupancy: CellOccupancy::default(),
        seeded_from: None,
    }
}

fn test_orchestrator(db: LocalDb, jj_binary: String) -> (Orchestrator, tempfile::TempDir) {
    let config = tempfile::tempdir().unwrap();
    let index = SearchIndex::open_or_create(config.path().join("search-index.db")).unwrap();
    let db_state = Arc::new(DbState::new(Arc::new(db), Arc::new(index)));
    let services = Arc::new(TestServicesBuilder::new().with_git(RealGitClient).build());
    let orch = Orchestrator::builder(
        db_state,
        services,
        config.path().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(jj_binary)
    .build();
    crate::common::unit_test_defaults(&orch);
    (orch, config)
}

async fn registered_project(db: &LocalDb, repository: &Path) {
    let repository = repository.to_string_lossy().into_owned();
    db.write(move |conn| {
            let repository = repository.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES ('proj-1', 'default', 'Project', 'proj', ?1, 'main', 1, 1)",
                    params![repository.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}

fn commit_runtime_entrypoint(repo: &Path) {
    std::fs::create_dir_all(repo.join("scripts")).unwrap();
    std::fs::write(repo.join(RUNTIME_ENTRYPOINT), "// runtime\n").unwrap();
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-q", "-m", "runtime"]);
}

fn launch(selector: Option<&str>) -> DevInstanceLaunchRequest {
    launch_from(selector, None)
}

fn launch_from(selector: Option<&str>, checkout: Option<&Path>) -> DevInstanceLaunchRequest {
    DevInstanceLaunchRequest {
        project_id: "proj-1".into(),
        selector: selector.map(str::to_string),
        checkout: checkout.map(|path| path.to_string_lossy().into_owned()),
        executor: None,
        source_terminal_session_id: None,
        seed: "empty".into(),
        env: Default::default(),
    }
}

#[test]
fn caller_overrides_reach_the_runtime_command_line() {
    let mut request = launch(Some("feature/drill"));
    assert_eq!(
        runtime_args("feature/drill", &request),
        [
            RUNTIME_ENTRYPOINT,
            "--branch",
            "feature/drill",
            "--seed",
            "empty"
        ],
        "a launch without overrides keeps its command line"
    );
    request.env = std::collections::BTreeMap::from([
        ("CAIRN_API_URL".into(), "http://10.255.255.1:1".into()),
        ("RUST_LOG".into(), "cairn=debug,a=b".into()),
    ]);
    assert_eq!(
        runtime_args("feature/drill", &request)[5..],
        [
            "--env",
            "CAIRN_API_URL=http://10.255.255.1:1",
            "--env",
            "RUST_LOG=cairn=debug,a=b"
        ]
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn an_implicit_launch_names_the_callers_own_checkout() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping an_implicit_launch_names_the_callers_own_checkout: jj not resolvable");
        return;
    };
    let checkout = tempfile::TempDir::new().unwrap();
    init_project(checkout.path());
    commit_runtime_entrypoint(checkout.path());

    let worktrees = tempfile::TempDir::new().unwrap();
    let sibling = worktrees.path().join("sibling");
    git(
        checkout.path(),
        &[
            "worktree",
            "add",
            "-b",
            "feature/sibling",
            sibling.to_str().unwrap(),
        ],
    );

    let db = cairn_core_base::storage::migrated_test_db("dev-instance-caller-checkout.db").await;
    registered_project(&db, checkout.path()).await;
    let (orch, _config) = test_orchestrator(db, bin);

    let from_project = resolve_launch_coordinate(&orch, &launch_from(None, None))
        .await
        .unwrap();
    assert_eq!(from_project.selector, "main");

    let from_sibling =
        resolve_launch_coordinate(&orch, &launch_from(None, Some(sibling.as_path())))
            .await
            .unwrap();
    assert_eq!(
        from_sibling.selector, "feature/sibling",
        "an implicit launch names the branch the caller is standing on"
    );

    assert_ne!(
        launch_session_key(&from_project),
        launch_session_key(&from_sibling),
        "two branches must not share one launch session"
    );

    let stranger = tempfile::TempDir::new().unwrap();
    init_project(stranger.path());
    git(stranger.path(), &["checkout", "-q", "-b", "unrelated"]);
    let from_stranger = resolve_launch_coordinate(&orch, &launch_from(None, Some(stranger.path())))
        .await
        .unwrap();
    assert_eq!(
        from_stranger.selector, "main",
        "an unproven checkout falls back to the project's own"
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_detached_checkout_is_named_by_the_branch_at_its_commit() {
    let Some(bin) = jj_bin() else {
        eprintln!(
            "skipping a_detached_checkout_is_named_by_the_branch_at_its_commit: jj not resolvable"
        );
        return;
    };
    let checkout = tempfile::TempDir::new().unwrap();
    init_project(checkout.path());
    commit_runtime_entrypoint(checkout.path());
    git(
        checkout.path(),
        &["checkout", "-q", "-b", "agent/proj-3232-builder-1"],
    );
    for step in ["first", "second"] {
        std::fs::write(checkout.path().join(format!("{step}.rs")), step).unwrap();
        git(checkout.path(), &["add", "-A"]);
        git(checkout.path(), &["commit", "-q", "-m", step]);
    }
    git(checkout.path(), &["checkout", "-q", "main"]);

    let worktrees = tempfile::TempDir::new().unwrap();
    let cell = worktrees.path().join("slot-1");
    git(
        checkout.path(),
        &[
            "worktree",
            "add",
            "--detach",
            cell.to_str().unwrap(),
            "agent/proj-3232-builder-1",
        ],
    );
    assert!(
        git_stdout(&cell, &["branch", "--show-current"]).is_empty(),
        "the fixture only means anything if the cell's head is detached"
    );

    let db = cairn_core_base::storage::migrated_test_db("dev-instance-detached.db").await;
    registered_project(&db, checkout.path()).await;
    let (orch, _config) = test_orchestrator(db, bin);

    let resolved = resolve_launch_coordinate(&orch, &launch_from(None, Some(cell.as_path())))
        .await
        .unwrap();
    assert_eq!(
        resolved.selector, "agent/proj-3232-builder-1",
        "the branch at the commit names the instance; the commit is a storage address"
    );
    assert_eq!(
        resolved.commit_id,
        git_stdout(&cell, &["rev-parse", "HEAD"]),
        "naming the instance by a branch does not change which commit gets built"
    );

    git(&cell, &["checkout", "-q", "HEAD~1"]);
    let refusal = resolve_launch_coordinate(&orch, &launch_from(None, Some(cell.as_path())))
        .await
        .expect_err("a commit no branch names cannot key an instance");
    let DevInstanceLaunchFailure::WorkingCopyCoordinateUnproven { diagnostic } = refusal else {
        panic!("expected a typed working-copy refusal, got {refusal:?}");
    };
    assert!(
        diagnostic.contains("--branch <selector>"),
        "the refusal says what to do: {diagnostic}"
    );
}

#[test]
fn a_jobs_own_checkout_is_claimed_by_the_cell_that_holds_it() {
    let cells = vec![
        cell_state(
            "proj-1",
            "/cells/slot-1",
            Some(ResidencyHolder::Job {
                job_id: "job-3241".into(),
            }),
        ),
        cell_state(
            "proj-1",
            "/cells/slot-2",
            Some(ResidencyHolder::DevInstance {
                instance_id: "proj-1:main".into(),
            }),
        ),
        cell_state(
            "proj-2",
            "/cells/slot-3",
            Some(ResidencyHolder::Job {
                job_id: "job-other".into(),
            }),
        ),
    ];

    assert_eq!(
        cell_job_for_checkout(&cells, "proj-1", Path::new("/cells/slot-1/src/deep")),
        Some("job-3241".to_string()),
        "a launch from anywhere inside a job's cell is that job's checkout"
    );
    assert_eq!(
        cell_job_for_checkout(&cells, "proj-1", Path::new("/cells/slot-2")),
        None,
        "a dev instance's own cell is not a job's work"
    );
    assert_eq!(
        cell_job_for_checkout(&cells, "proj-1", Path::new("/cells/slot-3")),
        None,
        "another project's cell never claims this project's launch"
    );
    assert_eq!(
        cell_job_for_checkout(&cells, "proj-1", Path::new("/somewhere/else")),
        None,
        "an operator's own checkout belongs to no job, and falls through to the store"
    );
    assert_eq!(
        cell_job_for_checkout(&cells, "proj-1", Path::new("/cells/slot-10")),
        None,
        "a sibling cell whose name shares a prefix is a different checkout"
    );
}

fn attach_cells(
    orch: &Orchestrator,
    cells: Vec<cairn_common::executor_protocol::PersistentCellState>,
) -> mpsc::UnboundedReceiver<cairn_common::executor_protocol::ExecutorMessage> {
    use cairn_common::executor_protocol::{
        ExecutorAdvertisement, ExecutorCapabilities, ExecutorIdentity, ExecutorSubstrateReport,
        FleetSnapshot,
    };
    let (sender, receiver) = mpsc::unbounded_channel();
    let advertisement = ExecutorAdvertisement {
        identity: ExecutorIdentity {
            device_id: "device-a".into(),
            executor_id: "executor-a".into(),
            display_name: "Executor A".into(),
        },
        capabilities: ExecutorCapabilities {
            cross_linux_targets: Vec::new(),
            os: std::env::consts::OS.into(),
            arch: std::env::consts::ARCH.into(),
            logical_cores: 1,
            concurrency_capacity: None,
            toolchains: Vec::new(),
            projects_served: Vec::new(),
            disk_budget_bytes: None,
            memory_budget_bytes: None,
            sandbox: None,
            toolchain_detection: None,
            build_prerequisites: None,
            containment: None,
            page_call_programs: None,
            github_credential: None,
            publish_isolation: None,
            windows_isolation: None,
            machine_services: Vec::new(),
            credential_floor_service_residents: false,
            resident_output_end: false,
            terminal_command_hold: false,
            service_recovery: false,
            service_bounds: None,
            command_cgroups: None,
            fence_unavailable: None,
            isolated_bucket_projections: false,
            memory_limited_cargo_jobs: false,
            external_program_residents: false,
            node: None,
        },
        current_load: 0,
        observed_at_unix_ms: 0,
        liveness_observed_at_unix_ms: None,
        facts_stale_refresh_blocked: None,
        last_refresh: None,
        node_scratches: Vec::new(),
    };
    let generation = orch
        .fleet
        .attach_advertised_executor(
            cairn_core::internal::fleet::ExecutorHello::current(advertisement),
            sender,
            false,
        )
        .expect("attach");
    assert!(
        orch.fleet.set_executor_snapshot(
            "executor-a",
            generation,
            FleetSnapshot {
                cells,
                ..FleetSnapshot::default()
            },
            ExecutorSubstrateReport::default(),
        ),
        "the fixture only means anything if the fleet accepted the snapshot"
    );
    receiver
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_launch_from_a_job_cell_sharing_mains_tip_is_named_by_the_job() {
    let Some(bin) = jj_bin() else {
        eprintln!(
                "skipping a_launch_from_a_job_cell_sharing_mains_tip_is_named_by_the_job: jj not resolvable"
            );
        return;
    };
    let checkout = tempfile::TempDir::new().unwrap();
    init_project(checkout.path());
    commit_runtime_entrypoint(checkout.path());
    git(
        checkout.path(),
        &["branch", "agent/proj-3241-builder-1", "main"],
    );

    let worktrees = tempfile::TempDir::new().unwrap();
    let cell = worktrees.path().join("slot-1");
    git(
        checkout.path(),
        &[
            "worktree",
            "add",
            "--detach",
            cell.to_str().unwrap(),
            "agent/proj-3241-builder-1",
        ],
    );
    assert_eq!(
        git_stdout(&cell, &["rev-parse", "HEAD"]),
        git_stdout(checkout.path(), &["rev-parse", "main"]),
        "the fixture only means anything if the job's tip and main's are one commit"
    );

    let db = cairn_core_base::storage::migrated_test_db("dev-instance-shared-tip.db").await;
    registered_project(&db, checkout.path()).await;
    db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                     VALUES ('issue-1', 'proj-1', 3241, 'Running list', 'active', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, triggered_by, seq)
                     VALUES ('exec-1', 'recipe-1', 'issue-1', 'proj-1', 'running', 1, 'user', 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment, branch)
                     VALUES ('job-3241', 'exec-1', 'issue-1', 'proj-1', 'Builder', 'running', 1, 1, 'builder', 'agent/proj-3241-builder-1')",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let (orch, _config) = test_orchestrator(db, bin);

    let unowned = resolve_launch_coordinate(&orch, &launch_from(None, Some(cell.as_path())))
        .await
        .unwrap();
    assert_eq!(
        unowned.selector, "main",
        "with nothing holding the checkout, inverting the shared commit answers the default \
             branch — the loss the provenance step exists to prevent"
    );

    let _executor = attach_cells(
        &orch,
        vec![cell_state(
            "proj-1",
            cell.to_str().unwrap(),
            Some(ResidencyHolder::Job {
                job_id: "job-3241".into(),
            }),
        )],
    );

    let owned = resolve_launch_coordinate(
        &orch,
        &launch_from(None, Some(cell.join("scripts").as_path())),
    )
    .await
    .unwrap();
    assert_eq!(
        owned.selector, "agent/proj-3241-builder-1",
        "the job the cell is held for names the instance, so provenance has to be asked \
             before the commit is inverted"
    );
    assert_eq!(
        owned.commit_id, unowned.commit_id,
        "naming the instance by its job does not change which commit gets built"
    );
    assert_eq!(
        owned.owner_ref.and_then(|owner| owner.issue_number),
        Some(3241),
        "this is what the Running panel renders as `#<issue>` instead of `main`"
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_commit_several_branches_share_is_named_the_same_way_every_time() {
    let Some(bin) = jj_bin() else {
        eprintln!(
                "skipping a_commit_several_branches_share_is_named_the_same_way_every_time: jj not resolvable"
            );
        return;
    };
    let checkout = tempfile::TempDir::new().unwrap();
    init_project(checkout.path());
    commit_runtime_entrypoint(checkout.path());
    git(checkout.path(), &["branch", "agent/proj-1-builder-0"]);
    git(checkout.path(), &["branch", "agent/proj-2-builder-0"]);

    let worktrees = tempfile::TempDir::new().unwrap();
    let cell = worktrees.path().join("slot-1");
    git(
        checkout.path(),
        &[
            "worktree",
            "add",
            "--detach",
            cell.to_str().unwrap(),
            "main",
        ],
    );

    let db = cairn_core_base::storage::migrated_test_db("dev-instance-shared-tip.db").await;
    registered_project(&db, checkout.path()).await;
    let (orch, _config) = test_orchestrator(db, bin);

    let first = resolve_launch_coordinate(&orch, &launch_from(None, Some(cell.as_path())))
        .await
        .unwrap();
    let second = resolve_launch_coordinate(&orch, &launch_from(None, Some(cell.as_path())))
        .await
        .unwrap();
    assert_eq!(first.selector, "main");
    assert_eq!(
        launch_session_key(&first),
        launch_session_key(&second),
        "one checkout is one instance, however many branches sit on its commit"
    );
}

#[test]
fn a_coordinate_is_buildable_only_when_it_carries_the_runtime() {
    let repo = tempfile::TempDir::new().unwrap();
    init_project(repo.path());
    let git_client = RealGitClient;
    let without_runtime = git_stdout(repo.path(), &["rev-parse", "HEAD"]);

    let absent = "0000000000000000000000000000000000000000";
    prove_buildable_coordinate(&git_client, repo.path(), "main", absent)
        .expect_err("an absent commit cannot host an instance");

    commit_runtime_entrypoint(repo.path());
    let buildable = git_stdout(repo.path(), &["rev-parse", "HEAD"]);
    assert!(prove_buildable_coordinate(&git_client, repo.path(), "main", &buildable).is_ok());
    assert!(
        prove_buildable_coordinate(&git_client, repo.path(), "main", &without_runtime).is_err(),
        "the proof is about the resolved commit, not the checkout's current state"
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn implicit_launch_resolves_the_live_checkouts_head() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping implicit_launch_resolves_the_live_checkouts_head: jj not resolvable");
        return;
    };
    let checkout = tempfile::TempDir::new().unwrap();
    init_project(checkout.path());
    commit_runtime_entrypoint(checkout.path());
    let db = cairn_core_base::storage::migrated_test_db("dev-instance-implicit.db").await;
    registered_project(&db, checkout.path()).await;
    let (orch, _config) = test_orchestrator(db, bin);

    let resolved = resolve_launch_coordinate(&orch, &launch(None))
        .await
        .unwrap();
    assert_eq!(
        resolved.selector, "main",
        "the instance is keyed by the branch, not the commit, so its build cache survives a commit"
    );
    assert_eq!(
        resolved.commit_id,
        git_stdout(checkout.path(), &["rev-parse", "HEAD"])
    );

    std::fs::write(checkout.path().join("later.rs"), "later\n").unwrap();
    git(checkout.path(), &["add", "-A"]);
    git(checkout.path(), &["commit", "-q", "-m", "later"]);
    let advanced = resolve_launch_coordinate(&orch, &launch(None))
        .await
        .unwrap();
    assert_eq!(
        advanced.commit_id,
        git_stdout(checkout.path(), &["rev-parse", "HEAD"])
    );
    assert_ne!(advanced.commit_id, resolved.commit_id);

    let explicit = resolve_launch_coordinate(&orch, &launch(Some("main")))
        .await
        .unwrap();
    assert_eq!(explicit.commit_id, advanced.commit_id);
    assert!(matches!(
        resolve_launch_coordinate(&orch, &launch(Some("agent/never-published"))).await,
        Err(DevInstanceLaunchFailure::SelectorNotFound { .. })
    ));
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn implicit_launch_refuses_when_no_coordinate_can_be_proven() {
    let Some(bin) = jj_bin() else {
        eprintln!(
            "skipping implicit_launch_refuses_when_no_coordinate_can_be_proven: jj not resolvable"
        );
        return;
    };
    let checkout = tempfile::TempDir::new().unwrap();
    git(checkout.path(), &["init", "-q", "-b", "main"]);
    let db = cairn_core_base::storage::migrated_test_db("dev-instance-unproven.db").await;
    registered_project(&db, checkout.path()).await;
    let (orch, _config) = test_orchestrator(db, bin);

    assert!(
        matches!(
            resolve_launch_coordinate(&orch, &launch(None)).await,
            Err(DevInstanceLaunchFailure::WorkingCopyCoordinateUnproven { .. })
        ),
        "a checkout with no commit has nothing to build and says so"
    );
}

#[tokio::test]
async fn a_selector_naming_an_agent_branch_resolves_the_work_it_belongs_to() {
    let (orch, _config, _checkout) =
        orchestrator_with_a_builder_node("dev-instance-owner.db").await;

    let owner = issue_owner_for_selector(&orch, "proj-1", "agent/proj-3104-builder-1")
        .await
        .expect("an agent branch names the issue its job belongs to");
    assert_eq!(owner.issue_number, Some(3104));
    assert_eq!(owner.project_key.as_deref(), Some("proj"));
    assert_eq!(
        owner.node_kind.as_deref(),
        Some("Builder"),
        "the node's display name, read from the same job column an execution home reads"
    );
    assert_eq!(
        owner.job_id, None,
        "a dev instance is the operator's build of that work, not the job's execution home, \
             and lease adoption keys off job_id"
    );

    assert!(
        issue_owner_for_selector(&orch, "proj-1", "main")
            .await
            .is_none(),
        "a branch no job minted names no work, and the instance names itself"
    );
}

async fn orchestrator_with_a_builder_node(
    db_name: &str,
) -> (Orchestrator, tempfile::TempDir, tempfile::TempDir) {
    let db = cairn_core_base::storage::migrated_test_db(db_name).await;
    let checkout = tempfile::TempDir::new().unwrap();
    registered_project(&db, checkout.path()).await;
    db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                     VALUES ('issue-1', 'proj-1', 3104, 'Running list', 'active', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, triggered_by, seq)
                     VALUES ('exec-1', 'recipe-1', 'issue-1', 'proj-1', 'running', 1, 'user', 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment, branch)
                     VALUES ('job-1', 'exec-1', 'issue-1', 'proj-1', 'Builder', 'running', 1, 1, 'builder', 'agent/proj-3104-builder-1')",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let (orch, config) = test_orchestrator(db, "jj".to_string());
    (orch, config, checkout)
}

#[tokio::test]
async fn a_node_uri_and_its_branch_name_the_same_instance() {
    let (orch, _config, _checkout) =
        orchestrator_with_a_builder_node("dev-instance-node-uri.db").await;
    let canonical =
        async |selector: &str| canonical_selector(&orch, "proj-1", selector, Some("main")).await;

    assert_eq!(
        canonical("cairn://p/proj/3104/1/builder").await.unwrap(),
        "agent/proj-3104-builder-1",
        "a node URI names work, and the branch that node minted is what gets built"
    );
    assert_eq!(
        canonical("agent/proj-3104-builder-1").await.unwrap(),
        "agent/proj-3104-builder-1",
        "both spellings key one instance, so they share its home, database, ports, and cache"
    );
    assert_eq!(
        canonical("main").await.unwrap(),
        "main",
        "the project's own default branch still resolves as before"
    );

    assert!(matches!(
        canonical("cairn://p/proj/9999/1/builder").await,
        Err(DevInstanceLaunchFailure::SelectorNotFound { .. })
    ));
    assert!(matches!(
        canonical("cairn://p/proj/3104").await,
        Err(DevInstanceLaunchFailure::InvalidSelector { .. })
    ));
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_launch_resolved_against_another_repository_is_refused() {
    let Some(bin) = jj_bin() else {
        eprintln!(
            "skipping a_launch_resolved_against_another_repository_is_refused: jj not resolvable"
        );
        return;
    };
    let checkout = tempfile::TempDir::new().unwrap();
    init_project(checkout.path());
    let db = cairn_core_base::storage::migrated_test_db("dev-instance-foreign-repo.db").await;
    registered_project(&db, checkout.path()).await;
    let (orch, _config) = test_orchestrator(db, bin);

    let refusal = resolve_launch_coordinate(&orch, &launch(None))
        .await
        .expect_err("a repository that is not the Cairn application cannot be launched");
    let DevInstanceLaunchFailure::UnbuildableCoordinate { diagnostic } = refusal else {
        panic!("expected a typed unbuildable-coordinate refusal, got {refusal:?}");
    };
    assert!(diagnostic.contains(RUNTIME_ENTRYPOINT), "{diagnostic}");
    assert!(
        diagnostic.contains(&git_stdout(checkout.path(), &["rev-parse", "HEAD"])),
        "the refusal names the commit that was resolved: {diagnostic}"
    );

    commit_runtime_entrypoint(checkout.path());
    assert!(
        resolve_launch_coordinate(&orch, &launch(None))
            .await
            .is_ok(),
        "the same checkout launches once it can host the runtime"
    );
}

#[test]
fn branch_key_is_stable_and_bounded() {
    assert!(stable_branch_key(&"a".repeat(100)).len() <= 48);
}

#[test]
fn dev_instance_placement_is_transferable() {
    let acquisition = ResidencyAcquireRequest {
        dev_setup_memory_bytes: NATIVE_DEV_MEMORY_BYTES,
        dev_home_actor: Some(home_owner::LaunchActor::Operator),
        explicit_executor_name: Some("mac".into()),
        holder: ResidencyHolder::DevInstance {
            instance_id: "p:main".into(),
        },
        executor: None,
        owner_ref: None,
        selector: Some("main".into()),
        repository: RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "p".into(),
            absolute_path: "/repo".into(),
        },
        initial_base_commit: "abc".into(),
        footprint: ResidencyFootprint::default(),
        death_policy: OwnerDeathPolicy {
            heartbeat_timeout_ms: LEASE_TIMEOUT_MS,
            reclaim_grace_ms: RECLAIM_GRACE_MS,
        },
        priority: CellPriority::AgentInteractive,
        wait_horizon_unix_ms: 1,
        waiting_since_unix_ms: 0,
    };
    let request = cairn_core::internal::fleet::residency_placement_request_for_test(&acquisition);
    assert_eq!(request.pinned_executor_id, None);
    assert!(matches!(
        request.repository,
        RepositoryLocator::ManagedObjects { .. }
    ));
    assert_eq!(request.base_commit, "abc");
    assert_eq!(request.executor.unwrap().name.as_deref(), Some("mac"));
    assert_eq!(
        request.resource_reservation.memory_bytes,
        NATIVE_DEV_MEMORY_BYTES
    );
}

#[test]
fn stale_process_generations_are_rejected_after_start() {
    let event = ResidentProcessEvent {
        holder: ResidencyHolder::DevInstance {
            instance_id: "p:main".into(),
        },
        incarnation_id: "incarnation".into(),
        cell_epoch: 1,
        process_key: PROCESS_KEY.into(),
        process_generation: 4,
        event: ResidentProcessEventKind::State {
            status: ResidentProcessStatus::Exited {
                exit_signal: None,
                finished_at_unix_ms: 1,
                exit_code: Some(0),
                restartable: true,
                executor_lost: false,
                evidence: None,
            },
        },
    };
    assert!(!is_current_process_generation(&event, 5));
    assert!(is_current_process_generation(&event, 4));
}

#[test]
fn branch_advance_targets_only_the_matching_live_dev_instance() {
    let mut matching = cell_state(
        "proj-1",
        "/matching",
        Some(ResidencyHolder::DevInstance {
            instance_id: "proj-1:feature".into(),
        }),
    );
    matching.residency.as_mut().unwrap().selector = Some("agent/proj-1-builder-0".into());
    matching.cell_epoch = 7;

    let mut other_branch = matching.clone();
    other_branch.cell_id = "other-branch".into();
    other_branch.residency.as_mut().unwrap().selector = Some("agent/proj-2-builder-0".into());

    let mut terminal = matching.clone();
    terminal.cell_id = "terminal".into();
    terminal.residency.as_mut().unwrap().holder = ResidencyHolder::Job {
        job_id: "job".into(),
    };

    let fences = live_branch_instance_fences(
        cairn_common::executor_protocol::FleetSnapshot {
            cells: vec![matching, other_branch, terminal],
            ..Default::default()
        },
        "proj-1",
        "agent/proj-1-builder-0",
    );
    assert_eq!(fences.len(), 1);
    assert_eq!(fences[0].cell_epoch, 7);
    assert!(matches!(
        fences[0].holder,
        ResidencyHolder::DevInstance { .. }
    ));
}

#[test]
fn readiness_marker_survives_chunk_boundaries() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut buffer = b"noise\nCAIRN_DEV_INSTANCE_READY={\"appUrl\":\"http://app\",".to_vec();
    emit_readiness(&tx, &mut buffer);
    assert!(rx.try_recv().is_err());
    buffer.extend_from_slice(b"\"runnerUrl\":\"http://runner\"}\n");
    emit_readiness(&tx, &mut buffer);
    assert_eq!(
        rx.try_recv().unwrap(),
        DevInstanceLaunchEvent::Ready {
            readiness: DevInstanceReadiness {
                app_url: "http://app".into(),
                runner_url: "http://runner".into(),
            },
        }
    );
}
#[test]
fn issue_teardown_targets_completed_owner_and_preserves_active_owner() {
    let mut completed = cell_state(
        "proj-1",
        "/completed",
        Some(ResidencyHolder::DevInstance {
            instance_id: "proj-1:completed".into(),
        }),
    );
    completed.residency.as_mut().unwrap().owner_ref = Some(CellOwnerRef {
        project_id: "proj-1".into(),
        project_key: Some("proj".into()),
        issue_number: Some(1),
        job_id: Some("completed-job".into()),
        execution_seq: Some(1),
        node_kind: Some("builder".into()),
    });
    completed.residency.as_mut().unwrap().selector = Some("agent/proj-1-builder".into());

    let mut active = completed.clone();
    active.cell_id = "active".into();
    active
        .residency
        .as_mut()
        .unwrap()
        .owner_ref
        .as_mut()
        .unwrap()
        .job_id = Some("active-job".into());

    let fences = issue_instance_fences(
        cairn_common::executor_protocol::FleetSnapshot {
            cells: vec![completed, active],
            ..Default::default()
        },
        "proj-1",
        &["completed-job".into()],
        &["agent/proj-1-builder".into()],
    );
    assert_eq!(fences.len(), 1);
    assert_eq!(
        fences[0].holder,
        ResidencyHolder::DevInstance {
            instance_id: "proj-1:completed".into()
        }
    );
}

#[test]
fn issue_teardown_matches_issue_attributed_instances_without_jobs_by_branch() {
    let make_cell = |branch: &str, issue_number, job_id: Option<&str>| {
        let mut cell = cell_state(
            "proj-1",
            branch,
            Some(ResidencyHolder::DevInstance {
                instance_id: format!("proj-1:{branch}:{}", job_id.unwrap_or("dev")),
            }),
        );
        let residency = cell.residency.as_mut().unwrap();
        residency.selector = Some(branch.into());
        residency.owner_ref = Some(CellOwnerRef {
            project_id: "proj-1".into(),
            project_key: Some("proj".into()),
            issue_number: Some(issue_number),
            job_id: job_id.map(str::to_owned),
            execution_seq: None,
            node_kind: Some("builder".into()),
        });
        cell
    };
    let branch = "agent/proj-1-builder";
    let matching = make_cell(branch, 1, None);
    let expected_holder = matching.residency.as_ref().unwrap().holder.clone();

    let fences = issue_instance_fences(
        cairn_common::executor_protocol::FleetSnapshot {
            cells: vec![
                matching,
                make_cell("agent/proj-2-builder", 2, None),
                make_cell(branch, 1, Some("active-job")),
            ],
            ..Default::default()
        },
        "proj-1",
        &["completed-job".into()],
        &[branch.into()],
    );
    assert_eq!(fences.len(), 1);
    assert_eq!(fences[0].holder, expected_holder);
}

#[test]
fn issue_teardown_sweeps_legacy_unattributed_instance_by_branch() {
    let mut orphan = cell_state(
        "proj-1",
        "/orphan",
        Some(ResidencyHolder::DevInstance {
            instance_id: "proj-1:orphan".into(),
        }),
    );
    orphan.residency.as_mut().unwrap().selector = Some("agent/proj-1-builder".into());

    let fences = issue_instance_fences(
        cairn_common::executor_protocol::FleetSnapshot {
            cells: vec![orphan],
            ..Default::default()
        },
        "proj-1",
        &["completed-job".into()],
        &["agent/proj-1-builder".into()],
    );
    assert_eq!(fences.len(), 1);
}
