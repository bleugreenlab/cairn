//! The security pin for workspace-held project configuration: a planted,
//! trusted, committed in-tree `.cairn/` (setup, check, recipe, workflow and
//! service) in a project whose row selects the Workspace store is never
//! executed, through the real dispatch path.
//!
//! That the Workspace resolver never reads the code tree is pinned at the
//! resolver (`project_source` and `project_config_store` tests); this fixture
//! pins what dispatch, checks, listings and a real executor do with it. An
//! executor runs only the setup its prepared `ExecutorConfig` carries and never
//! reads a checkout's `.cairn/`, so the empty-store project is pinned at the
//! prepared config rather than by a second real execution.

use super::*;
use crate::config::project_config_store::{ProjectConfigStore, StoreEffect};
use crate::config::project_source_context::ProjectSourceContext;
use crate::execution::checks::{
    check_execution_enabled, checks_contract_at_commit, load_checks_contract_at_commit,
    load_checks_contract_at_commit_detailed, CommitChecksContractError,
};
use crate::project_services::supervisor::{OwnerSources, SourceProvider};
use crate::project_services::ServiceOwner;
use cairn_common::identity::PrincipalRef;
use cairn_config::library::{ListedStatus, Origin};

fn git(dir: &Path, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .current_dir(dir)
        .args(args)
        .output()
        .unwrap();
    assert!(output.status.success(), "git {args:?}: {output:?}");
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

fn write(root: &Path, rel: &str, body: &str) {
    let path = root.join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, body).unwrap();
}

/// Setup runs confined to its cell, so its marker is a cell-relative file name
/// (found afterwards with [`left_anywhere`]); check commands never run, so
/// theirs may name any path.
fn config_yaml(setup_marker: &str, check_marker: &Path, check: &str) -> String {
    format!(
        "setupCommands:\n  - \"printf ran > {setup_marker}\"\nchecks:\n  {check}:\n    command: \"printf ran > '{}'\"\n    policy: gate\n    when: write\n",
        check_marker.display(),
    )
}

/// Whether a file named `name` exists anywhere under `root`.
fn left_anywhere(root: &Path, name: &str) -> bool {
    let Ok(entries) = std::fs::read_dir(root) else {
        return false;
    };
    entries.flatten().any(|entry| {
        let Ok(kind) = entry.file_type() else {
            return false;
        };
        (kind.is_file() && entry.file_name() == name)
            || (kind.is_dir() && left_anywhere(&entry.path(), name))
    })
}

const SERVICE_MAIN: &str = "export default {};\n";

fn recipe(name: &str) -> String {
    format!("cairnVersion: 1\nname: {name}\ntrigger: manual\nnodes: []\nedges: []\n")
}

/// A committed checkout whose `.cairn/` declares everything under `tree-*`
/// names, with setup and check commands that would leave `tree-*` markers.
fn plant_checkout(root: &Path, markers: &Path) -> (PathBuf, String) {
    let checkout = root.join("checkout");
    std::fs::create_dir_all(&checkout).unwrap();
    git(&checkout, &["init", "-q", "-b", "main"]);
    git(&checkout, &["config", "user.email", "test@example.com"]);
    git(&checkout, &["config", "user.name", "Test"]);
    write(
        &checkout,
        ".cairn/config.yaml",
        &config_yaml("tree-setup-ran", &markers.join("tree-check"), "tree-check"),
    );
    write(
        &checkout,
        ".cairn/recipes/tree-recipe.yaml",
        &recipe("Tree Recipe"),
    );
    write(
        &checkout,
        ".cairn/workflows/tree-flow/workflow.yaml",
        "name: Tree Flow\ndescription: planted\n",
    );
    write(&checkout, ".cairn/workflows/tree-flow/main.ts", "// tree\n");
    write(
        &checkout,
        ".cairn/services/tree-service/service.yaml",
        "name: Tree\ndescription: planted\n",
    );
    write(
        &checkout,
        ".cairn/services/tree-service/main.ts",
        SERVICE_MAIN,
    );
    write(&checkout, "file", "code\n");
    // A test script an in-tree project's package.json would make a declared
    // check, run without a fence profile.
    write(
        &checkout,
        "package.json",
        "{\"scripts\":{\"test\":\"printf ran\"}}\n",
    );
    // Setup output is ignored, as dependency trees are; an untracked file would
    // fail the executor's clean-tree check after preparation.
    write(&checkout, ".gitignore", "*-setup-ran\n");
    git(&checkout, &["add", "-A"]);
    git(&checkout, &["commit", "-qm", "planted"]);
    let commit = git(&checkout, &["rev-parse", "HEAD"]);
    (checkout, commit)
}

async fn register_workspace_project(orch: &Orchestrator, id: &str, checkout: &Path) {
    orch.db
        .local
        .execute(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, repository_id, context,
                docs_enabled, default_branch, next_issue_number, created_at, updated_at,
                is_workspace, config_source)
             VALUES (?1, 'default', ?1, ?1, ?2, ?1, '', 1, 'main', 1, 1, 1, 0, 'workspace')",
            (id.to_string(), checkout.to_string_lossy().into_owned()),
        )
        .await
        .unwrap();
    // Even the operator's trust in the checkout must not admit its `.cairn/`.
    crate::config::trust_for_test(checkout, id);
}

fn creator() -> PrincipalRef {
    PrincipalRef::Machine {
        device_id: "acceptance".into(),
    }
}

fn colocated_request(id: &str, checkout: &Path, base: &str) -> CellRequest {
    CellRequest {
        request_id: format!("{id}-request"),
        attempt_id: "attempt".into(),
        project_id: id.into(),
        repository: RepositoryLocator::ColocatedPath {
            project_id: id.into(),
            repository_id: id.into(),
            absolute_path: checkout.to_string_lossy().into_owned(),
        },
        base_commit: base.into(),
        command: "true".into(),
        command_class: cairn_common::executor_protocol::CellCommandClass::Other,
        placement_work_class: cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
        owner: None,
        cwd: String::new(),
        env: Vec::new(),
        priority: CellPriority::ReviewCheck,
        wait_horizon_unix_ms: unix_time_ms() + 120_000,
        waiting_since_unix_ms: 0,
        timeout_ms: 60_000,
        mutation_policy: MutationPolicy::PureVerdict,
        requesting_job_id: None,
        affinity_key: None,
        executor: None,
        pinned_executor_id: None,
        placement_mobility: Default::default(),
        verdict_platforms: Vec::new(),
        avoided_executor_ids: Vec::new(),
        project_requirements: Default::default(),
        command_resource_identity: None,
        resource_reservation: Default::default(),
        learned_estimate: None,
        scratch_sync: None,
        home_affinity: None,
        publication: None,
        required_peer_features: Vec::new(),
        fenced_spawn: false,
    }
}

/// Run `request` on a real executor fleet configured with exactly what
/// dispatch prepared, the way a machine receives its config and a grant.
async fn execute_on_machine(
    machine_home: &Path,
    config: ExecutorConfig,
    request: CellRequest,
) -> CellOutcome {
    let machine_home = machine_home.to_path_buf();
    let machine = cairn_exec::blocking::offload(move || {
        cairn_exec::Fleet::new(
            cairn_exec::ExecutorRuntime::new(machine_home).with_established_occupancy_lineage(),
        )
    })
    .await;
    let summary = cairn_common::executor_protocol::OfferSummary {
        shared_memory_grant_id: None,
        headroom: None,
        command_class: Default::default(),
        request_id: request.request_id.clone(),
        attempt_id: request.attempt_id.clone(),
        project_id: request.project_id.clone(),
        repository: request.repository.clone(),
        base_commit: request.base_commit.clone(),
        reservation: request.resource_reservation.clone(),
        admission_kind: CellAdmissionKind::Command,
        interactive: false,
        priority: request.priority,
        waiting_since_unix_ms: 0,
        wait_horizon_unix_ms: request.wait_horizon_unix_ms,
        predicted_cost_ms: None,
        execution_residency: None,
    };
    let claiming = machine.clone();
    cairn_exec::blocking::offload(move || {
        claiming.configure(config);
        claiming
            .try_claim("workspace-entry", &summary)
            .expect("an idle machine claims the offer");
        assert!(claiming.bind_request_identity(&summary.request_id));
        assert!(claiming.consume_claim("workspace-entry", &summary.reservation));
    })
    .await;
    machine.run_granted(request, None).await
}

async fn listed_ids(
    orch: &Arc<Orchestrator>,
    id: &str,
) -> (
    Vec<(String, Origin, ListedStatus)>,
    Vec<String>,
    Vec<String>,
) {
    let roots = crate::config::library_roots::load(&orch.db.local, &orch.config_dir, Some(id))
        .await
        .unwrap();
    let recipes = crate::config::recipes::list_recipe_rows(&roots)
        .unwrap()
        .into_iter()
        .filter(|row| row.origin.is_project())
        .map(|row| (row.name, row.origin, row.status))
        .collect();
    let (workflow_orch, workflow_project) = (orch.clone(), id.to_string());
    let workflows = tokio::task::spawn_blocking(move || {
        workflow_orch
            .list_workflow_configs(None, Some(&workflow_project))
            .unwrap()
            .into_iter()
            .map(|workflow| workflow.id)
            .collect()
    })
    .await
    .unwrap();
    let services = OwnerSources
        .open(orch, id, &ServiceOwner::Project)
        .await
        .unwrap()
        .list()
        .unwrap()
        .into_iter()
        .map(|listing| listing.id)
        .collect();
    (recipes, workflows, services)
}

/// No check contract is acquired for a Workspace project through the
/// automatic or manual helpers, and the refusal precedes any code-tree read:
/// an object repository that does not exist would otherwise surface as a
/// read error rather than the S2 refusal.
async fn assert_no_check_contract(orch: &Orchestrator, id: &str, checkout: &Path, commit: &str) {
    let context = ProjectSourceContext::load_in(&orch.db.local, &orch.config_dir, id)
        .await
        .unwrap();
    let absent_repository = orch.config_dir.join("no-object-repository");
    assert!(checks_contract_at_commit(&context.source(), checkout, commit).is_none());
    assert!(checks_contract_at_commit(&context.source(), &absent_repository, commit).is_none());
    assert!(
        !check_execution_enabled(&orch.db.local, &orch.config_dir, id)
            .await
            .unwrap()
    );
    let manual = load_checks_contract_at_commit_detailed(
        &orch.db.local,
        &orch.config_dir,
        id,
        &absent_repository,
        commit,
    )
    .await;
    assert!(
        matches!(manual, Err(CommitChecksContractError::WorkspaceDisabled)),
        "manual acquisition must refuse before reading any tree: {}",
        match &manual {
            Ok(_) => "a contract was acquired".to_string(),
            Err(error) => error.manual_diagnostic(commit),
        }
    );
    assert!(
        load_checks_contract_at_commit(&orch.db.local, &orch.config_dir, id, checkout, commit)
            .await
            .is_none()
    );
    // Nor does the code tree's package.json sanction an unfenced run.
    assert!(
        !crate::mcp::handlers::run::is_declared_check(
            orch,
            id,
            &checkout.to_string_lossy(),
            "bun run test",
        )
        .await
    );
}

#[tokio::test]
async fn a_workspace_project_runs_store_policy_and_leaves_its_planted_tree_inert() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path().join("home");
    let markers = temp.path().join("markers");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&markers).unwrap();
    let orch = Arc::new(test_orchestrator(&home).await);

    // Store-backed project: every definition differs from the tree's.
    let (checkout, commit) = plant_checkout(&temp.path().join("ws"), &markers);
    register_workspace_project(&orch, "ws", &checkout).await;
    let store = ProjectConfigStore::initialize(&home, "ws", &creator()).unwrap();
    let store_config = config_yaml(
        "store-setup-ran",
        &markers.join("store-check"),
        "store-check",
    );
    let head = store.snapshot().unwrap();
    store
        .transaction(
            head.sha(),
            &creator(),
            "Seed workspace configuration",
            &[
                StoreEffect::Write {
                    path: "config.yaml".into(),
                    bytes: store_config.clone().into_bytes(),
                },
                StoreEffect::Write {
                    path: "recipes/store-recipe.yaml".into(),
                    bytes: recipe("Store Recipe").into_bytes(),
                },
                StoreEffect::Write {
                    path: "workflows/store-flow/workflow.yaml".into(),
                    bytes: b"name: Store Flow\ndescription: store\n".to_vec(),
                },
                StoreEffect::Write {
                    path: "workflows/store-flow/main.ts".into(),
                    bytes: b"// store\n".to_vec(),
                },
                StoreEffect::Write {
                    path: "services/store-service/service.yaml".into(),
                    bytes: b"name: Store\ndescription: store\n".to_vec(),
                },
                StoreEffect::Write {
                    path: "services/store-service/main.ts".into(),
                    bytes: SERVICE_MAIN.as_bytes().to_vec(),
                },
            ],
        )
        .unwrap();

    // Real dispatch preparation carries the store's setup, not the tree's, with
    // the checkout still the population root.
    let pool = Fleet::default();
    let mut request = colocated_request("ws", &checkout, &commit);
    let prepared = pool
        .prepare_execution(&orch, &mut request)
        .await
        .unwrap_or_else(|outcome| panic!("dispatch refused the store config: {outcome:?}"));
    let config = prepared.executor_config.clone();
    assert_eq!(config.setup_commands, ["printf ran > store-setup-ran"]);
    // Warm, dispatch re-reads no blob: each source-context load it makes
    // resolves HEAD with one git process, whatever the store holds.
    let census = head.repo_path().to_path_buf();
    let before = crate::config::project_config_store::spawn_census::count(&census);
    pool.prepare_execution(&orch, &mut colocated_request("ws", &checkout, &commit))
        .await
        .unwrap_or_else(|outcome| panic!("dispatch refused the store config: {outcome:?}"));
    let spawned = crate::config::project_config_store::spawn_census::count(&census) - before;
    assert!(
        spawned <= 2,
        "warm dispatch preparation spawned {spawned} store git processes"
    );
    assert_eq!(
        config.population_source_root.as_deref(),
        Some(checkout.to_str().unwrap())
    );

    assert_no_check_contract(&orch, "ws", &checkout, &commit).await;
    let (recipes, workflows, services) = listed_ids(&orch, "ws").await;
    assert_eq!(
        recipes,
        [(
            "store-recipe".to_string(),
            Origin::Project { key: "ws".into() },
            ListedStatus::Active
        )],
        "the store recipe is the trusted project layer and the tree's is absent"
    );
    assert_eq!(workflows, ["store-flow"]);
    assert_eq!(services, ["store-service"]);

    // A store that declares nothing: the tree is still inert, not a fallback.
    let (bare_checkout, bare_commit) = plant_checkout(&temp.path().join("bare"), &markers);
    register_workspace_project(&orch, "bare", &bare_checkout).await;
    ProjectConfigStore::initialize(&home, "bare", &creator()).unwrap();
    let mut bare_request = colocated_request("bare", &bare_checkout, &bare_commit);
    let bare_prepared = pool
        .prepare_execution(&orch, &mut bare_request)
        .await
        .unwrap_or_else(|outcome| panic!("dispatch refused an empty store: {outcome:?}"));
    assert!(bare_prepared.executor_config.setup_commands.is_empty());
    assert!(bare_prepared.executor_config.populate.is_empty());
    assert_no_check_contract(&orch, "bare", &bare_checkout, &bare_commit).await;
    let (recipes, workflows, services) = listed_ids(&orch, "bare").await;
    assert!(recipes.is_empty(), "{recipes:?}");
    assert!(workflows.is_empty(), "{workflows:?}");
    assert!(services.is_empty(), "{services:?}");

    // Last, because it needs a machine that can launch processes: a real
    // executor runs exactly what dispatch prepared, so the store's setup runs
    // and the tree's setup and both checks never do.
    let outcome = execute_on_machine(&temp.path().join("machine-ws"), config, request).await;
    assert!(
        matches!(
            outcome,
            CellOutcome::Completed {
                exit_code: Some(0),
                ..
            }
        ),
        "{outcome:?}"
    );
    assert!(
        left_anywhere(&temp.path().join("machine-ws"), "store-setup-ran")
            || left_anywhere(&checkout, "store-setup-ran"),
        "the store's setup ran in the executor's cell"
    );
    assert!(
        !left_anywhere(temp.path(), "tree-setup-ran"),
        "the tree's setup never ran"
    );
    for marker in ["store-check", "tree-check"] {
        assert!(!markers.join(marker).exists(), "{marker} ran");
    }
}
