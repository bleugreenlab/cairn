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
use crate::config::project_source_context::ProjectSourceContext;
use crate::execution::checks::{
    checks_contract_at_commit, load_checks_contract_at_commit,
    load_checks_contract_at_commit_detailed, CommitChecksContractError,
};
use cairn_common::identity::PrincipalRef;
use cairn_config::library::{ListedStatus, Origin};
use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect};
use cairn_fleet::project_services::sources::{OwnerSources, SourceProvider};
use cairn_fleet::project_services::ServiceOwner;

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
        sealed_workspace_check: None,
        command_resource_identity: None,
        resource_reservation: Default::default(),
        learned_estimate: None,
        scratch_sync: None,
        pin_basis: None,
        explicit_executor_name: None,
        resident_executor_id: None,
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
        affinity_key: None,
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
        .open(orch.as_ref(), id, &ServiceOwner::Project)
        .await
        .unwrap()
        .list()
        .unwrap()
        .into_iter()
        .map(|listing| listing.id)
        .collect();
    (recipes, workflows, services)
}

/// Every acquisition uses the selected snapshot, including when no code object
/// repository is available. An empty store never borrows planted tree checks.
async fn assert_store_check_contract(orch: &Orchestrator, id: &str, checkout: &Path, commit: &str) {
    let context = ProjectSourceContext::load_in(&orch.db.local, &orch.config_dir, id)
        .await
        .unwrap();
    let expected = crate::config::project_settings::load_checks_contract(&context.source());
    let absent_repository = orch.config_dir.join("no-object-repository");
    for objects in [checkout, absent_repository.as_path()] {
        let loaded = checks_contract_at_commit(&context.source(), objects, commit);
        assert_eq!(loaded.is_some(), expected.is_some());
        if let Some(loaded) = loaded {
            assert_eq!(
                loaded.governing_revision,
                cairn_config::project_source::ConfigRevision::WorkspaceCommit {
                    project_id: id.into(),
                    sha: context.workspace.as_ref().unwrap().sha().into(),
                }
            );
            let mut names = loaded.contract.checks.keys().collect::<Vec<_>>();
            names.sort();
            let mut wanted = expected.as_ref().unwrap().checks.keys().collect::<Vec<_>>();
            wanted.sort();
            assert_eq!(names, wanted);
            assert!(!loaded.contract.checks.contains_key("tree-check"));
        }
    }
    let manual = load_checks_contract_at_commit_detailed(
        &orch.db.local,
        &orch.config_dir,
        id,
        &absent_repository,
        commit,
    )
    .await;
    if expected.is_some() {
        let loaded = manual.unwrap();
        assert!(loaded.workspace_policy.is_some());
        assert!(loaded.contract.checks.contains_key("store-check"));
    } else {
        assert!(matches!(
            manual,
            Err(CommitChecksContractError::Missing | CommitChecksContractError::NoChecks)
        ));
    }
    assert_eq!(
        load_checks_contract_at_commit(&orch.db.local, &orch.config_dir, id, checkout, commit)
            .await
            .is_some(),
        expected.is_some()
    );
    // The code tree's package.json still does not sanction an unfenced run.
    assert!(
        !crate::runs::batches::sandbox_policy::is_declared_check(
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
        .prepare_execution(orch.residency_ports().as_ref(), &mut request)
        .await
        .unwrap_or_else(|outcome| panic!("dispatch refused the store config: {outcome:?}"));
    let config = prepared.executor_config.clone();
    assert_eq!(config.setup_commands, ["printf ran > store-setup-ran"]);
    // Warm, dispatch re-reads no blob: each source-context load it makes
    // resolves HEAD with one git process, whatever the store holds.
    let census = head.repo_path().to_path_buf();
    let before = cairn_core_base::project_config_store::spawn_census::count(&census);
    pool.prepare_execution(
        orch.residency_ports().as_ref(),
        &mut colocated_request("ws", &checkout, &commit),
    )
    .await
    .unwrap_or_else(|outcome| panic!("dispatch refused the store config: {outcome:?}"));
    let spawned = cairn_core_base::project_config_store::spawn_census::count(&census) - before;
    assert!(
        spawned <= 2,
        "warm dispatch preparation spawned {spawned} store git processes"
    );
    assert_eq!(
        config.population_source_root.as_deref(),
        Some(checkout.to_str().unwrap())
    );

    assert_store_check_contract(&orch, "ws", &checkout, &commit).await;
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
        .prepare_execution(orch.residency_ports().as_ref(), &mut bare_request)
        .await
        .unwrap_or_else(|outcome| panic!("dispatch refused an empty store: {outcome:?}"));
    assert!(bare_prepared.executor_config.setup_commands.is_empty());
    assert!(bare_prepared.executor_config.populate.is_empty());
    assert_store_check_contract(&orch, "bare", &bare_checkout, &bare_commit).await;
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

/// Publication after sealing must not alter preparation, while ordinary batches
/// continue to read Live policy. Both still populate code from the checkout.
#[tokio::test]
async fn queued_workspace_check_keeps_its_sealed_preparation_after_publication() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    let orch = Arc::new(test_orchestrator(&home).await);
    let (checkout, code) = plant_checkout(temp.path(), temp.path());
    register_workspace_project(&orch, "sealed", &checkout).await;
    let store = ProjectConfigStore::initialize(&home, "sealed", &creator()).unwrap();
    let initial = store.snapshot().unwrap();
    store.transaction(initial.sha(), &creator(), "first", &[StoreEffect::Write {
        path: "config.yaml".into(),
        bytes: b"setupCommands: ['printf old > old-setup-ran']\nrequires: [github-credential]\nextraInputs: {rust: ['store-only/**']}\nchecks: {unit: {command: 'true'}}\n".to_vec(),
    }]).unwrap();
    let snapshot = store.snapshot().unwrap();
    let source = cairn_config::project_source::ProjectConfigSource::Workspace {
        snapshot: &snapshot,
    };
    let policy = crate::config::project_settings::load_execution_project_policy(&source).unwrap();
    let mut request = colocated_request("sealed", &checkout, &code);
    request.sealed_workspace_check = Some(cairn_common::executor_protocol::WorkspaceCheckConfig {
        project_id: "sealed".into(),
        sha: snapshot.sha().into(),
        setup_commands: policy.setup_commands.clone(),
        populate: policy.populate.clone(),
        requires: policy.requires.clone(),
        runner_inputs: crate::execution::check_identity::runner_inputs_json(
            &std::collections::HashMap::from([("rust".into(), vec!["store-only/**".into()])]),
        ),
    });
    store
        .transaction(
            snapshot.sha(),
            &creator(),
            "second",
            &[StoreEffect::Write {
                path: "config.yaml".into(),
                bytes: b"setupCommands: ['printf new > new-setup-ran']\n".to_vec(),
            }],
        )
        .unwrap();
    let fleet = Fleet::default();
    let prepared = fleet
        .prepare_execution(orch.residency_ports().as_ref(), &mut request)
        .await
        .unwrap();
    assert_eq!(
        prepared.executor_config.setup_commands,
        policy.setup_commands
    );
    assert_eq!(
        prepared.executor_config.population_source_root.as_deref(),
        checkout.to_str()
    );
    assert!(request
        .project_requirements
        .capabilities
        .contains(&cairn_common::executor_protocol::ProjectCapability::GithubCredential));
    let payload = request
        .env
        .iter()
        .find(|(key, _)| key == cairn_fleet::check_declaration::CHECK_RUNNER_INPUTS_ENV)
        .unwrap();
    assert!(payload.1.contains("store-only/**"));
    assert!(!payload.1.contains("tree"));
    let mut live = colocated_request("sealed", &checkout, &code);
    let current = fleet
        .prepare_execution(orch.residency_ports().as_ref(), &mut live)
        .await
        .unwrap();
    assert_eq!(
        current.executor_config.setup_commands,
        ["printf new > new-setup-ran"]
    );
    assert!(current.executor_config.populate.is_empty());
    assert!(!live
        .env
        .iter()
        .any(|(key, _)| key == cairn_fleet::check_declaration::CHECK_RUNNER_INPUTS_ENV));
    // Deleting a derived view is not losing a retained snapshot.
    std::fs::remove_dir_all(snapshot.definitions_root()).unwrap();
    let rebuilt = store.snapshot_at(snapshot.sha()).unwrap();
    assert_eq!(
        rebuilt.file("config.yaml").unwrap(),
        snapshot.file("config.yaml").unwrap()
    );
}

/// Run the repository's real runner helper, `loadExtraInputs`, the way a
/// scoped runner in a checkpoint's command does: against `checkout`, with the
/// cell's sealed declarations when it has them. Returns the declared globs.
fn runner_helper_reads(checkout: &Path, sealed: Option<&str>) -> String {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let mut command = std::process::Command::new(crate::env::resolve_sidecar("bun"));
    command
        .arg("-e")
        .arg(
            "const { loadExtraInputs } = await import(process.env.HELPER);\n\
             const inputs = loadExtraInputs(process.env.CHECKOUT, 'rust');\n\
             console.log(JSON.stringify(Object.fromEntries(inputs)));",
        )
        .current_dir(&repo)
        .env("HELPER", repo.join("scripts/lib/extra-inputs.ts"))
        .env("CHECKOUT", checkout)
        .env_remove(cairn_fleet::check_declaration::CHECK_RUNNER_INPUTS_ENV);
    if let Some(sealed) = sealed {
        command.env(
            cairn_fleet::check_declaration::CHECK_RUNNER_INPUTS_ENV,
            sealed,
        );
    }
    let output = command.output().expect("bun runs the runner helper");
    assert!(
        output.status.success(),
        "runner helper failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

/// A workflow checkpoint is a verdict like any configured lane: in a Workspace
/// project it is sealed through the same seal, so the checkout's planted
/// `extraInputs` never reach the real runner helper its command may invoke, a
/// later store publication does not reach its queued cell, and dispatch
/// refuses that cell once the seal is taken off it.
#[tokio::test]
async fn a_workspace_checkpoint_seals_store_runner_inputs_over_planted_extra_inputs() {
    use crate::execution::check_identity::runner_inputs_json;
    use crate::execution::checks::{job_verdict_request, JobVerdictTarget};
    use cairn_fleet::check_declaration::CHECK_RUNNER_INPUTS_ENV;

    let temp = tempfile::tempdir().unwrap();
    let home = temp.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    let orch = Arc::new(test_orchestrator(&home).await);
    let (checkout, _) = plant_checkout(temp.path(), temp.path());
    let mut planted = std::fs::read_to_string(checkout.join(".cairn/config.yaml")).unwrap();
    planted.push_str("extraInputs:\n  rust:planted-crate:\n    - tree-planted/**\n");
    write(&checkout, ".cairn/config.yaml", &planted);
    // The evaluated tree carries the real helper, which speaks the protocol.
    let helper = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../scripts/lib/extra-inputs.ts");
    write(
        &checkout,
        "scripts/lib/extra-inputs.ts",
        &std::fs::read_to_string(helper).unwrap(),
    );
    // Positive control: unsealed, the helper reads the planted declaration.
    let unsealed_reads = runner_helper_reads(&checkout, None);
    assert!(
        unsealed_reads.contains("tree-planted/**"),
        "{unsealed_reads}"
    );
    git(&checkout, &["add", "-A"]);
    git(&checkout, &["commit", "-qm", "plant extraInputs"]);
    let code = git(&checkout, &["rev-parse", "HEAD"]);
    register_workspace_project(&orch, "gate", &checkout).await;
    let store = ProjectConfigStore::initialize(&home, "gate", &creator()).unwrap();
    let checkpoint = |coordinate: &str| {
        job_verdict_request(
            &orch,
            &orch.db.local,
            JobVerdictTarget {
                project_id: "gate".into(),
                project_key: "gate".into(),
                repository: checkout.to_string_lossy().into_owned(),
                store_dir: checkout.clone(),
                coordinate: coordinate.into(),
            },
            "job",
            "verify",
            "bun scripts/check-rust.ts",
        )
    };

    // A store that declares nothing seals an empty set, never the checkout's.
    let empty = checkpoint(&code).await.unwrap();
    let empty = empty.item.sealed_workspace_check.unwrap();
    assert_eq!(empty.sha, store.snapshot().unwrap().sha());
    assert_eq!(
        empty.runner_inputs,
        runner_inputs_json(&std::collections::HashMap::new())
    );
    assert!(empty.setup_commands.is_empty());
    assert_eq!(
        runner_helper_reads(&checkout, Some(&empty.runner_inputs)).trim(),
        "{}"
    );

    // A store with preparation and declarations but no checks still seals.
    let initial = store.snapshot().unwrap();
    store
        .transaction(
            initial.sha(),
            &creator(),
            "declare",
            &[StoreEffect::Write {
                path: "config.yaml".into(),
                bytes: b"setupCommands: ['printf store > store-setup-ran']\nextraInputs: {'rust:store-crate': ['store-only/**']}\n".to_vec(),
            }],
        )
        .unwrap();
    let snapshot = store.snapshot().unwrap();
    let request = checkpoint(&code).await.unwrap();
    let seal = request.item.sealed_workspace_check.clone().unwrap();
    assert_eq!(seal.sha, snapshot.sha());
    assert_eq!(seal.setup_commands, ["printf store > store-setup-ran"]);
    assert!(seal.runner_inputs.contains("store-only/**"));
    assert!(!seal.runner_inputs.contains("tree-planted"));

    // Published after sealing: must reach neither preparation nor runners.
    store
        .transaction(
            snapshot.sha(),
            &creator(),
            "republish",
            &[StoreEffect::Write {
                path: "config.yaml".into(),
                bytes: b"setupCommands: ['printf new > new-setup-ran']\nextraInputs: {'rust:newer-crate': ['newer/**']}\n".to_vec(),
            }],
        )
        .unwrap();
    let wire = crate::execution::wire::build_check_batch_wire(
        &request.into_batch(MutationPolicy::PureVerdict),
        "checkpoint-request".into(),
        "attempt".into(),
        None,
        Vec::new(),
        Vec::new(),
    );
    let process_inputs = &wire.items[0]
        .process
        .env
        .iter()
        .find(|(key, _)| key == CHECK_RUNNER_INPUTS_ENV)
        .expect("the checkpoint's process carries its sealed declarations")
        .1;
    assert_eq!(process_inputs, &seal.runner_inputs);
    let fleet = Fleet::default();
    let mut cell = wire.request;
    let unsealed = CellRequest {
        sealed_workspace_check: None,
        ..cell.clone()
    };
    let prepared = fleet
        .prepare_execution(orch.residency_ports().as_ref(), &mut cell)
        .await
        .unwrap();
    assert_eq!(
        prepared.executor_config.setup_commands,
        ["printf store > store-setup-ran"]
    );
    let cell_inputs = cell
        .env
        .iter()
        .filter(|(key, _)| key == CHECK_RUNNER_INPUTS_ENV)
        .map(|(_, value)| value)
        .collect::<Vec<_>>();
    assert_eq!(cell_inputs, [&seal.runner_inputs]);
    // What the cell hands the helper is the store's, over the planted file.
    let sealed_reads = runner_helper_reads(&checkout, Some(cell_inputs[0]));
    assert_eq!(sealed_reads.trim(), r#"{"store-crate":["store-only/**"]}"#);

    // The same verdict cell without its seal is refused, not prepared from HEAD.
    match fleet
        .prepare_execution(orch.residency_ports().as_ref(), &mut unsealed.clone())
        .await
    {
        Err(CellOutcome::Unavailable { diagnostic, .. }) => {
            assert_eq!(diagnostic, Fleet::UNSEALED_WORKSPACE_CHECK)
        }
        Err(other) => panic!("unexpected refusal: {other:?}"),
        Ok(_) => panic!("an unsealed Workspace check was prepared"),
    }

    // An evaluated runner helper that predates sealed declarations would read
    // the checkout's file instead, so the checkpoint fails closed.
    write(
        &checkout,
        "scripts/lib/extra-inputs.ts",
        "export function loadExtraInputs() { return checkoutConfig; }\n",
    );
    git(&checkout, &["commit", "-qam", "old helper"]);
    let old = git(&checkout, &["rev-parse", "HEAD"]);
    let refused = checkpoint(&old).await.err().unwrap();
    assert!(
        refused.contains("sealed runner-input protocol v1"),
        "{refused}"
    );
}
