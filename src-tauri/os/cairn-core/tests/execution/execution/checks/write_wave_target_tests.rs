use crate::execution::checks_status::complete_input_projection_tests::{
    armed_fixture, ProjectionFixture as _,
};
use cairn_checks::cache::reusable_verdict_for_plan;
use cairn_checks::write_wave::plan::{
    self, FixReplanning, PlannedWriteWave, Replan, WriteWavePlanning,
};
use cairn_core::config::project_source::ProjectConfigSource;
use cairn_core::execution::checks::{
    checks_contract_at_commit, parse_commit_checks_contract, WriteCheckTarget,
};
use cairn_core::execution::lint_baseline::in_tree_contract;
use cairn_core::execution::selection::CheckPlan;
use cairn_core::runs::branch::BranchResolution;
use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};
use cairn_core_base::jj::{logical_tree_hash, JjEnv};
use cairn_core_base::storage::LocalDb;
use cairn_fleet::check_declaration::{ContentTransport, CHANGED_FILES_CONTENT_ENV};
use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn plan_write_wave(planning: WriteWavePlanning) -> Option<Result<PlannedWriteWave, String>> {
    plan::plan_write_wave(planning, in_tree_contract)
}

fn replan_onto_fix(planning: FixReplanning) -> Result<Replan, String> {
    plan::replan_onto_fix(planning, in_tree_contract)
}

fn commit(repo: &Path, files: &[(&str, &str)], message: &str) -> String {
    for (path, content) in files {
        let path = repo.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-q", "-m", message]);
    git_stdout(repo, &["rev-parse", "HEAD"])
}

// WHY: The parent must also select the check so a stale resolution yields a plausible verdict, not an obvious miss.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_sealed_write_plans_its_checks_against_the_commit_it_sealed() {
    let Some(bin) = jj_bin() else {
        return;
    };
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let repo = project.path().to_path_buf();
    init_project(&repo);
    cairn_core::config::trust_for_test(&repo, "project");
    let base = commit(
        &repo,
        &[
            (
                ".cairn/config.yaml",
                "checks:\n  fmt:\n    command: cargo fmt --check\n    impact:\n      - src/**\n    when: write\n",
            ),
            ("src/lib.rs", "fn before() {}\n"),
        ],
        "declare fmt",
    );
    git(&repo, &["checkout", "-q", "-b", "agent/feature"]);
    let parent = commit(&repo, &[("src/other.rs", "fn other() {}\n")], "parent");
    let sealed = commit(
        &repo,
        &[("src/lib.rs", "#[allow(dead_code)]\nfn before() {}\n")],
        "the write",
    );

    let jj = cairn_core_base::jj::environment(&bin, home.path());
    let coordinates = {
        let (jj, home, repo) = (jj.clone(), home.path().to_path_buf(), repo.clone());
        tokio::task::spawn_blocking(move || {
            cairn_core_base::jj::coordinate_repository(&jj, &home, &repo)
        })
        .await
        .unwrap()
        .unwrap()
    };
    let prepared_against = BranchResolution {
        project_id: "project".into(),
        repository_path: coordinates.clone(),
        object_repository_path: repo.clone(),
        rev: "agent/feature".into(),
        commit_id: parent.clone(),
        default_commit_id: base.clone(),
        default_branch: "main".into(),
    };

    let evaluated = WriteCheckTarget::Sealed {
        branch: &prepared_against,
        commit: &sealed,
    }
    .sealed_resolution()
    .expect("a sealed target resolves without the session");
    assert_eq!(evaluated.commit_id, sealed);

    let db = Arc::new(cairn_core_base::storage::migrated_test_db("write-wave-target.db").await);
    let plan_at = |head: &str| {
        let contract = checks_contract_at_commit(
            &ProjectConfigSource::InTree { checkout: &repo },
            &repo,
            head,
        )
        .expect("fmt is declared");
        assert_eq!(contract.governing_revision.in_tree_commit(), Some(head));
        let planning = WriteWavePlanning {
            governing_revision: contract.governing_revision.clone(),
            workspace_policy: None,
            jj: jj.clone(),
            repository: coordinates.clone(),
            object_repository: repo.clone(),
            head: head.to_string(),
            base: base.clone(),
            contract: contract.contract,
            db: db.clone(),
            project_id: "project".into(),
            job_id: "job".into(),
        };
        async move {
            tokio::task::spawn_blocking(move || plan_write_wave(planning))
                .await
                .unwrap()
                .expect("fmt applies to a src change")
                .unwrap()
        }
    };

    let wave = plan_at(&evaluated.commit_id).await;
    assert_eq!(
        wave.sealed_commit, sealed,
        "the slot materializes, and the observations record, the sealed commit"
    );
    let names: Vec<&str> = wave
        .keyed
        .iter()
        .map(|(plan, _)| plan.name.as_str())
        .collect();
    assert_eq!(names, ["fmt"]);
    assert_eq!(
        wave.tree_hash,
        logical_tree_hash(&jj, &coordinates, &sealed).unwrap(),
        "the observation's tree is the sealed commit's"
    );
    let shipped = wave
        .transport
        .get(CHANGED_FILES_CONTENT_ENV)
        .map(|value| value.lines().collect::<BTreeSet<_>>())
        .unwrap();
    assert!(shipped.contains("src/lib.rs"), "{shipped:?}");

    let stale = plan_at(&prepared_against.commit_id).await;
    assert_eq!(stale.sealed_commit, parent);
    assert_ne!(stale.tree_hash, wave.tree_hash);
    assert_ne!(
        stale.keyed[0].1, wave.keyed[0].1,
        "fmt's key moves with the edit"
    );

    let planning = |policy: Option<
        cairn_core::config::project_settings::ExecutionProjectPolicy,
    >| {
        WriteWavePlanning {
        governing_revision: match policy {
            Some(_) => cairn_config::project_source::ConfigRevision::WorkspaceCommit {
                project_id: "project".into(),
                sha: "store".into(),
            },
            None => cairn_config::project_source::ConfigRevision::InTreeCommit(sealed.clone()),
        },
        workspace_policy: policy,
        jj: jj.clone(), repository: coordinates.clone(), object_repository: repo.clone(),
        head: sealed.clone(), base: sealed.clone(),
        contract: parse_commit_checks_contract(
            b"checks:\n  stored:\n    command: echo selected {changedFiles}\n    fullCommand: echo whole-suite\n    impact: [elsewhere/**]\n    when: write\n  main-only:\n    command: echo main\n    when: main\n    mainCadence: {platforms: [linux], notify: testing}\n".to_vec(), &sealed,
        ).unwrap().contract,
        db: db.clone(), project_id: "project".into(), job_id: "job".into(),
    }
    };
    let in_tree = planning(None);
    assert!(
        tokio::task::spawn_blocking(move || plan_write_wave(in_tree))
            .await
            .unwrap()
            .is_none()
    );
    let policy = cairn_core::config::project_settings::ExecutionProjectPolicy {
        setup_commands: vec!["echo setup-one".into()],
        populate: Default::default(),
        requires: Vec::new(),
    };
    let workspace = planning(Some(policy.clone()));
    let config_only = tokio::task::spawn_blocking(move || plan_write_wave(workspace))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(config_only.keyed.len(), 1);
    assert_eq!(config_only.keyed[0].0.name, "stored");
    assert!(config_only.keyed[0].0.applies);
    assert_eq!(config_only.keyed[0].0.command, "echo whole-suite");
    let mut changed_policy = policy;
    changed_policy.setup_commands = vec!["echo setup-two".into()];
    let workspace = planning(Some(changed_policy));
    let changed_config = tokio::task::spawn_blocking(move || plan_write_wave(workspace))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_ne!(config_only.keyed[0].1, changed_config.keyed[0].1);
}

const MIGRATIONS_CONFIG: &str = "checks:\n  migrations:\n    command: bun run check:migrations\n    baseRelative: true\n    impact:\n      - src-tauri/turso_migrations/**\n  fmt:\n    command: cargo fmt --check\n    fixes: true\n    impact:\n      - src/**\n";
const MIGRATIONS: &str = "src-tauri/turso_migrations";

fn migration(name: &str) -> String {
    format!("{MIGRATIONS}/{name}")
}

fn rename(repo: &Path, from: &str, to: &str, message: &str) -> String {
    git(repo, &["mv", from, to]);
    commit(repo, &[], message)
}

fn coordinate(jj: &JjEnv, home: &Path, repo: &Path) -> PathBuf {
    cairn_core_base::jj::coordinate_repository(jj, home, repo).unwrap()
}

fn wave_planning(
    jj: &JjEnv,
    coordinates: &Path,
    repo: &Path,
    db: &Arc<LocalDb>,
    base: &str,
    head: &str,
) -> WriteWavePlanning {
    WriteWavePlanning {
        governing_revision: cairn_config::project_source::ConfigRevision::InTreeCommit(
            head.to_string(),
        ),
        workspace_policy: None,
        jj: jj.clone(),
        repository: coordinates.to_path_buf(),
        object_repository: repo.to_path_buf(),
        head: head.to_string(),
        base: base.to_string(),
        contract: checks_contract_at_commit(
            &ProjectConfigSource::InTree { checkout: repo },
            repo,
            head,
        )
        .expect("the head declares its checks")
        .contract,
        db: db.clone(),
        project_id: "project".into(),
        job_id: "job".into(),
    }
}

fn shipped(transport: &ContentTransport) -> BTreeSet<String> {
    transport
        .get(CHANGED_FILES_CONTENT_ENV)
        .map(|value| value.lines().map(str::to_string).collect())
        .expect("every wave ships its changed files")
}

fn key_of<'a>(wave: &'a [(CheckPlan, String)], name: &str) -> &'a str {
    wave.iter()
        .find(|(plan, _)| plan.name == name)
        .map(|(_, key)| key.as_str())
        .unwrap_or_else(|| panic!("{name} is planned"))
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_pure_rename_ships_its_destination_and_any_source_the_base_had() {
    let Some(bin) = jj_bin() else {
        return;
    };
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let repo = project.path().to_path_buf();
    init_project(&repo);
    cairn_core::config::trust_for_test(&repo, "project");
    let base = commit(
        &repo,
        &[
            (".cairn/config.yaml", MIGRATIONS_CONFIG),
            (
                &migration("0001_a.sql"),
                "-- lineage: shared\nCREATE TABLE a(id);\n",
            ),
        ],
        "main",
    );
    git(&repo, &["checkout", "-q", "-b", "agent/feature"]);
    commit(
        &repo,
        &[(
            &migration("0002_x.sql"),
            "-- lineage: shared\nCREATE TABLE x(id);\n",
        )],
        "add a migration",
    );
    let renamed_own = rename(
        &repo,
        &migration("0002_x.sql"),
        &migration("NEXT_x.sql"),
        "the number is the landing's",
    );
    let renamed_base = rename(
        &repo,
        &migration("0001_a.sql"),
        &migration("NEXT_a.sql"),
        "and rename one the base had",
    );

    let jj = cairn_core_base::jj::environment(&bin, home.path());
    let coordinates = {
        let (jj, home, repo) = (jj.clone(), home.path().to_path_buf(), repo.clone());
        tokio::task::spawn_blocking(move || coordinate(&jj, &home, &repo))
            .await
            .unwrap()
    };
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("rename-transport.db").await);
    for (head, expected) in [
        (renamed_own, vec![migration("NEXT_x.sql")]),
        (
            renamed_base,
            vec![
                migration("0001_a.sql"),
                migration("NEXT_a.sql"),
                migration("NEXT_x.sql"),
            ],
        ),
    ] {
        let planning = wave_planning(&jj, &coordinates, &repo, &db, &base, &head);
        let wave = tokio::task::spawn_blocking(move || plan_write_wave(planning))
            .await
            .unwrap()
            .expect("migrations applies to a migration change")
            .unwrap();
        assert_eq!(
            shipped(&wave.transport),
            expected.into_iter().collect::<BTreeSet<_>>(),
            "at {head}"
        );
    }
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_fix_landing_on_a_moved_head_re_verifies_with_that_heads_change() {
    let Some(bin) = jj_bin() else {
        return;
    };
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let repo = project.path().to_path_buf();
    init_project(&repo);
    cairn_core::config::trust_for_test(&repo, "project");
    let base = commit(
        &repo,
        &[
            (".cairn/config.yaml", MIGRATIONS_CONFIG),
            ("src/lib.rs", "fn a() {}\n"),
        ],
        "main",
    );
    git(&repo, &["checkout", "-q", "-b", "agent/feature"]);
    let planned_at = commit(
        &repo,
        &[
            ("src/lib.rs", "fn a()  {}\n"),
            (
                &migration("0002_x.sql"),
                "-- lineage: shared\nCREATE TABLE x(id);\n",
            ),
        ],
        "the write the wave was planned at",
    );
    let moved_to = rename(
        &repo,
        &migration("0002_x.sql"),
        &migration("NEXT_x.sql"),
        "the next write, committed while that wave ran",
    );
    let fixed = commit(
        &repo,
        &[("src/lib.rs", "fn a() {}\nfn b() {}\n")],
        "fix: apply write-check changes",
    );

    let jj = cairn_core_base::jj::environment(&bin, home.path());
    let coordinates = {
        let (jj, home, repo) = (jj.clone(), home.path().to_path_buf(), repo.clone());
        tokio::task::spawn_blocking(move || coordinate(&jj, &home, &repo))
            .await
            .unwrap()
    };
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("moved-head-fold.db").await);
    let plan = |head: &str| {
        let planning = wave_planning(&jj, &coordinates, &repo, &db, &base, head);
        async move {
            tokio::task::spawn_blocking(move || plan_write_wave(planning))
                .await
                .unwrap()
                .expect("both checks apply")
                .unwrap()
        }
    };
    let wave = plan(&planned_at).await;
    assert!(
        !shipped(&wave.transport).contains(&migration("NEXT_x.sql")),
        "the planned head never had the NEXT_ file"
    );

    let checks = checks_contract_at_commit(
        &ProjectConfigSource::InTree { checkout: &repo },
        &repo,
        &fixed,
    )
    .unwrap()
    .contract
    .checks;
    let replanning = FixReplanning {
        governing_revision: cairn_config::project_source::ConfigRevision::InTreeCommit(
            fixed.clone(),
        ),
        workspace_policy: None,
        jj: jj.clone(),
        repository: coordinates.clone(),
        object_repository: repo.clone(),
        base: base.clone(),
        head: fixed.clone(),
        checks,
        extra_inputs: HashMap::new(),
        plans: wave.keyed.iter().map(|(plan, _)| plan.clone()).collect(),
        keys_before: wave.keyed.iter().map(|(_, key)| key.clone()).collect(),
        folded_by: wave
            .keyed
            .iter()
            .position(|(plan, _)| plan.name == "fmt")
            .unwrap(),
        fixed_paths: vec!["src/lib.rs".to_string()],
        fix_landed_on_tested_base: false,
        db: db.clone(),
        project_id: "project".into(),
    };
    let (rekeyed, invalidated, _, transport) =
        tokio::task::spawn_blocking(move || replan_onto_fix(replanning))
            .await
            .unwrap()
            .unwrap();

    assert_eq!(
        shipped(&transport),
        BTreeSet::from([migration("NEXT_x.sql"), "src/lib.rs".to_string()]),
        "the fixed commit's lanes carry the fixed commit's change"
    );
    let migrations = wave
        .keyed
        .iter()
        .position(|(plan, _)| plan.name == "migrations")
        .unwrap();
    assert!(
        invalidated.contains(&migrations),
        "the newer head's migration change invalidated the planned verdict"
    );
    let own_wave = plan(&fixed).await;
    assert_eq!(
        key_of(&rekeyed, "migrations"),
        key_of(&own_wave.keyed, "migrations"),
        "the re-verified verdict is keyed as the fixed commit's own wave keys it"
    );
    assert_eq!(shipped(&transport), shipped(&own_wave.transport));
    let _ = moved_to;
}

const RELATED_CONFIG: &str = "checks:\n  related:\n    command: tool related {changedFiles}\n    impact:\n      - src/**\n    when: write\n";

fn record_pass(db: &Arc<LocalDb>, key: &str, tree: &str, commit: &str) {
    cairn_core::execution::cache::store_check_result(
        db.clone(),
        cairn_core::execution::cache::CheckResultCacheWrite {
            project_id: "project".into(),
            tree_hash: tree.into(),
            input_hash: key.into(),
            check_name: "related".into(),
            exit_code: 0,
            passed: true,
            output_tail: String::new(),
            duration_ms: 1,
            target_results_json: None,
            job_id: Some("job".into()),
            cached: Some(false),
            failure_kind: None,
            executor_id: None,
            executor_device_id: None,
            executor_connection_generation: None,
            executor_cell_id: None,
            executor_lease_epoch: None,
            executor_started_at_unix_ms: None,
            executor_finished_at_unix_ms: None,
            toolchain_fingerprint: None,
            defined_by_commit_sha: Some(commit.into()),
            environment_fingerprint: String::new(),
            verdict_platform: None,
            verdict_arch: None,
            verdict_environment_hash: None,
            transient_within_grace: false,
        },
    )
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn a_wave_narrowed_to_its_baseline_delta_keys_the_whole_branch_range() {
    let Some(bin) = jj_bin() else {
        return;
    };
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let repo = project.path().to_path_buf();
    init_project(&repo);
    cairn_core::config::trust_for_test(&repo, "project");
    let base = commit(
        &repo,
        &[
            (".cairn/config.yaml", RELATED_CONFIG),
            ("src/lib.rs", "lib\n"),
        ],
        "main",
    );
    git(&repo, &["checkout", "-q", "-b", "agent/feature"]);
    let first = commit(&repo, &[("src/a.rs", "a\n")], "first write");
    let second = commit(&repo, &[("src/b.rs", "b\n")], "second write");
    let fixed = commit(&repo, &[("src/c.rs", "c\n")], "a fixer's fold");

    let jj = cairn_core_base::jj::environment(&bin, home.path());
    let coordinates = {
        let (jj, home, repo) = (jj.clone(), home.path().to_path_buf(), repo.clone());
        tokio::task::spawn_blocking(move || coordinate(&jj, &home, &repo))
            .await
            .unwrap()
    };
    let recorded = Arc::new(cairn_core_base::storage::migrated_test_db("range-key.db").await);
    recorded
        .execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('project','default','Project','project','/tmp/project',1,1);
             INSERT INTO jobs(id,project_id,branch,status,created_at,updated_at)
               VALUES('job','project','agent/feature','running',1,1);",
        )
        .await
        .unwrap();
    let fresh = Arc::new(cairn_core_base::storage::migrated_test_db("range-key-fresh.db").await);
    let plan = |db: &Arc<LocalDb>, head: &str| {
        let planning = wave_planning(&jj, &coordinates, &repo, db, &base, head);
        async move {
            tokio::task::spawn_blocking(move || plan_write_wave(planning))
                .await
                .unwrap()
                .expect("related applies to a src change")
                .unwrap()
        }
    };

    let at_first = plan(&recorded, &first).await;
    assert_eq!(at_first.keyed[0].0.command, "tool related src/a.rs");
    record_pass(
        &recorded,
        key_of(&at_first.keyed, "related"),
        &at_first.tree_hash,
        &first,
    );

    let narrowed = plan(&recorded, &second).await;
    let whole = plan(&fresh, &second).await;
    assert_eq!(
        narrowed.keyed[0].0.command, "tool related src/b.rs",
        "the pass at the first write leaves only the second write's file to run"
    );
    assert_eq!(whole.keyed[0].0.command, "tool related src/a.rs src/b.rs");
    assert_eq!(
        key_of(&narrowed.keyed, "related"),
        key_of(&whole.keyed, "related"),
        "narrowing the run does not move the verdict's coordinate"
    );

    let checks = wave_planning(&jj, &coordinates, &repo, &fresh, &base, &second)
        .contract
        .checks;
    let entries = cairn_core_base::jj::tree_entries(&jj, &coordinates, &second).unwrap();
    let inputs = cairn_core::execution::inputs::ResolvedInputs::resolve(
        &checks,
        &HashMap::new(),
        &cairn_core::execution::inputs::TreeSnapshot::empty(),
    );
    let changed =
        cairn_core_base::jj::logical_changed_files(&jj, &coordinates, &base, &second).unwrap();
    let (_, manual_key) = cairn_core::execution::selection::manual_check_plan(
        &checks,
        &inputs,
        Some(&entries),
        &whole.tree_hash,
        "related",
        &repo,
        cairn_core::execution::check_identity::ChangeBasis::Unknown,
        Some(&changed),
    )
    .unwrap();
    assert_eq!(
        key_of(&narrowed.keyed, "related"),
        manual_key,
        "a related manual run at the same head answers for the wave"
    );

    let replan = |head: &str| {
        let planning = FixReplanning {
            governing_revision: cairn_config::project_source::ConfigRevision::InTreeCommit(
                head.to_string(),
            ),
            workspace_policy: None,
            jj: jj.clone(),
            repository: coordinates.clone(),
            object_repository: repo.clone(),
            base: base.clone(),
            head: head.to_string(),
            checks: checks.clone(),
            extra_inputs: HashMap::new(),
            plans: narrowed
                .keyed
                .iter()
                .map(|(plan, _)| plan.clone())
                .collect(),
            keys_before: narrowed.keyed.iter().map(|(_, key)| key.clone()).collect(),
            folded_by: 0,
            fixed_paths: Vec::new(),
            fix_landed_on_tested_base: false,
            db: recorded.clone(),
            project_id: "project".into(),
        };
        async move {
            tokio::task::spawn_blocking(move || replan_onto_fix(planning))
                .await
                .unwrap()
                .unwrap()
        }
    };
    let (unmoved, invalidated, _, _) = replan(&second).await;
    assert!(
        invalidated.is_empty(),
        "rekeying a narrowed lane at its own head finds its own key"
    );
    assert_eq!(unmoved[0].0.command, "tool related src/b.rs");

    let (rekeyed, invalidated, _, _) = replan(&fixed).await;
    let at_fix = plan(&fresh, &fixed).await;
    assert_eq!(invalidated, [0]);
    assert_eq!(
        rekeyed[0].0.command,
        "tool related src/a.rs src/b.rs src/c.rs"
    );
    assert_eq!(
        key_of(&rekeyed, "related"),
        key_of(&at_fix.keyed, "related"),
        "the rekeyed lane is keyed as the fixed commit's own wave keys it"
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn an_unrelated_write_requests_a_verdict_when_the_checkout_runtime_refuses_the_parent() {
    use cairn_checks::status::lane::{lane_existence, NodeCheckState, WaveCadence};
    use cairn_checks::verdict::LaneExistence;
    use cairn_core::execution::cache::OwnedHeadVerdictKeys;

    let Some(bin) = jj_bin() else { return };
    let mut f = armed_fixture("migrations").await;
    let repo = f.root.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    init_project(&repo);
    cairn_core::config::trust_for_test(&repo, "project");
    // WHY: Use a unique pin to isolate the synthetic toolchain expectation from PATH and installed toolchains.
    let pin = format!(
        "[toolchain]\npath = {:?}\n",
        f.root.path().join("fixture-toolchain")
    );
    let base = commit(
        &repo,
        &[
            (".cairn/config.yaml", MIGRATIONS_CONFIG),
            ("rust-toolchain.toml", &pin),
        ],
        "contract and checkout pin",
    );
    git(&repo, &["checkout", "-qb", "agent/feature"]);
    let a = commit(
        &repo,
        &[(
            &migration("NEXT_branch.sql"),
            "-- lineage: shared\nCREATE TABLE a(id);\n",
        )],
        "A adds a migration",
    );
    let b = commit(
        &repo,
        &[("README.md", "unrelated\n")],
        "B changes only documentation",
    );
    let jj = cairn_core_base::jj::environment(&bin, f.root.path());
    let store = coordinate(&jj, f.root.path(), &repo);
    // WHY: A new jj workspace can materialize the pin; this fixture needs a resident store without it.
    let store_pin = store.join("rust-toolchain.toml");
    if store_pin.exists() {
        std::fs::remove_file(store_pin).unwrap();
    }
    f.checks =
        checks_contract_at_commit(&ProjectConfigSource::InTree { checkout: &repo }, &repo, &b)
            .unwrap()
            .contract
            .checks;
    f.checks.retain(|name, _| name == "migrations");
    let planning = |head: &str| {
        let mut planning = wave_planning(&jj, &store, &repo, &f.db, &base, head);
        planning.project_id = "project-a".into();
        planning.job_id = "job-a".into();
        planning
    };
    let old_tools = cairn_checkenv::expected_toolchain_identity_in(&store);
    let pinned_tools = format!(
        "rustc=fixture-pinned;bun=fixture-{}",
        f.root.path().display()
    );
    let _expectation = cairn_checkenv::fixture_expected_toolchain(&repo, pinned_tools);
    let at_a = plan_write_wave(planning(&a)).unwrap().unwrap();
    let a_key = key_of(&at_a.keyed, "migrations").to_string();
    f.tools = old_tools;
    let coordinate = |head: &str, tree: &str| OwnedHeadVerdictKeys {
        base_lint: None,
        tree_hash: tree.into(),
        input_hashes: HashMap::from([("migrations".into(), a_key.clone())]),
        job_id: "job-a".into(),
        commit_sha: head.into(),
        base_commit: None,
        earlier_builds: Vec::new(),
        governing_revision: cairn_config::project_source::ConfigRevision::InTreeCommit(head.into()),
        expected_toolchain: String::new(),
    };
    let mut original = coordinate(&a, &at_a.tree_hash);
    original.expected_toolchain = f.tools.clone();
    f.observe(&original, true, "parent-pass");

    f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
    assert_ne!(
        f.tools, original.expected_toolchain,
        "the fixture distinguishes checkout from store"
    );
    let at_b = plan_write_wave(planning(&b)).unwrap().unwrap();
    let (plan, input) = at_b
        .keyed
        .iter()
        .find(|(plan, _)| plan.name == "migrations")
        .unwrap();
    assert_eq!(
        input, &a_key,
        "the unrelated write preserves the complete input hash"
    );
    let mut current = coordinate(&b, &at_b.tree_hash);
    current.expected_toolchain = f.tools.clone();
    if reusable_verdict_for_plan(
        f.db.clone(),
        "project-a",
        &cairn_config::project_source::ConfigRevision::InTreeCommit(b.clone()),
        plan,
        input,
        &[],
    )
    .is_none()
    {
        f.observe(&current, true, "current-pass");
    }
    let snapshot = f.snapshot(Some(&current), false);
    let lane = &snapshot.statuses[0];
    assert_eq!(lane.state, NodeCheckState::Passed, "{lane:?}");
    assert_eq!(
        lane_existence(lane, WaveCadence::default()),
        Some(LaneExistence::Complete)
    );
}
