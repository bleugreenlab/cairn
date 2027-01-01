use super::tests::run_git;
use cairn_core::db_records::DbProject;
use cairn_core::models::CreateProject;
use cairn_core::projects::crud::testing::{
    bracket_store_mutation, compare_and_set_default_branch, reconcile_default_branches,
    reconcile_project_repositories,
};
use cairn_core::projects::crud::{
    detect_default_branch_with_source, reconcile_recorded_default_branch,
    seed_workspace_project_db, DefaultBranchSource,
};
use cairn_core_base::projects::crud::{create_db, get_db};
use cairn_core_base::services::Clock;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use std::path::Path;
use std::sync::Arc;
use tempfile::tempdir;

struct FixedClock;
impl Clock for FixedClock {
    fn now(&self) -> i64 {
        1234
    }
    fn now_u64(&self) -> u64 {
        1234
    }
}

async fn migrated_db() -> LocalDb {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.keep().join("cairn.db"))
        .await
        .unwrap();
    db
}

fn orchestrator_over(db: LocalDb) -> cairn_core::internal::orchestrator::Orchestrator {
    orchestrator_emitting(db, Arc::default())
}

fn orchestrator_emitting(
    db: LocalDb,
    emitter: Arc<cairn_core_base::services::testing::CapturingEmitter>,
) -> cairn_core::internal::orchestrator::Orchestrator {
    let root = tempdir().unwrap().keep();
    let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let orch = cairn_core::internal::orchestrator::Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(Arc::new(db), search)),
        Arc::new(
            cairn_core_base::services::testing::TestServicesBuilder::new()
                .with_emitter(emitter)
                .build(),
        ),
        root,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    orch
}

fn git_stdout(repo: &Path, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {} failed: {}",
        args.join(" "),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

#[tokio::test]
async fn reconcile_project_repositories_repairs_existing_plain_folder() {
    let db = migrated_db().await;
    let repo = tempdir().unwrap();
    std::fs::write(repo.path().join("legacy.txt"), "legacy\n").unwrap();
    create_db(
        &db,
        &FixedClock,
        &CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: Some("legacy".to_string()),
            name: "Legacy".to_string(),
            key: "LEGACY".to_string(),
            repo_path: repo.path().to_string_lossy().to_string(),
        },
    )
    .await
    .unwrap();

    reconcile_project_repositories(&db).await;
    let head = git_stdout(repo.path(), &["rev-parse", "HEAD"]);
    reconcile_project_repositories(&db).await;

    assert!(repo.path().join(".git").exists());
    assert_eq!(git_stdout(repo.path(), &["rev-parse", "HEAD"]), head);
    assert!(
        git_stdout(repo.path(), &["ls-tree", "-r", "--name-only", "HEAD"])
            .lines()
            .any(|path| path == "legacy.txt")
    );
}

#[tokio::test]
async fn reconcile_project_repositories_skips_workspace_project() {
    let db = migrated_db().await;
    let workspace = tempdir().unwrap();
    seed_workspace_project_db(&db, &FixedClock, workspace.path())
        .await
        .unwrap();

    reconcile_project_repositories(&db).await;

    assert!(!workspace.path().join(".git").exists());
}

#[tokio::test]
async fn reconcile_default_branches_reads_recorded_origin_and_refuses_unsafe_switches() {
    use cairn_core_base::jj;

    let Some(binary) = jj::testing::jj_bin() else {
        return;
    };
    let root = tempdir().unwrap();
    let publisher = root.path().join("publisher");
    let origin = root.path().join("origin");
    let checkout = root.path().join("checkout");
    std::fs::create_dir(&publisher).unwrap();
    git_stdout(&publisher, &["init", "-q", "-b", "main"]);
    git_stdout(&publisher, &["config", "user.name", "Test"]);
    git_stdout(
        &publisher,
        &["config", "user.email", "test@example.invalid"],
    );
    std::fs::write(publisher.join("initial"), "initial\n").unwrap();
    git_stdout(&publisher, &["add", "initial"]);
    git_stdout(&publisher, &["commit", "-qm", "initial"]);
    git_stdout(
        &publisher,
        &["clone", "-q", "--bare", ".", origin.to_str().unwrap()],
    );
    git_stdout(
        &publisher,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    git_stdout(
        root.path(),
        &[
            "clone",
            "-q",
            origin.to_str().unwrap(),
            checkout.to_str().unwrap(),
        ],
    );
    git_stdout(&checkout, &["switch", "-qc", "feature"]);
    std::fs::create_dir(checkout.join(".cairn")).unwrap();
    let planted = checkout.join(".cairn/config.yaml");
    std::fs::write(&planted, "defaultBranch: planted\n").unwrap();
    let before_head = git_stdout(&checkout, &["rev-parse", "HEAD"]);
    let before_index = git_stdout(&checkout, &["ls-files", "--stage"]);
    let db = migrated_db().await;
    create_db(
        &db,
        &FixedClock,
        &CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: Some("p".to_string()),
            name: "p".to_string(),
            key: "p".to_string(),
            repo_path: checkout.to_string_lossy().into_owned(),
        },
    )
    .await
    .unwrap();
    let emitter = Arc::new(cairn_core_base::services::testing::CapturingEmitter::new());
    let orch = orchestrator_emitting(db, emitter.clone());
    let announced = || {
        let events = emitter.events_named("config-changed");
        assert!(events.iter().all(|event| *event
            == serde_json::json!({"entity_type": "project_settings", "project_id": "p"})));
        events.len()
    };
    let db = &orch.db.local;
    let jj = jj::environment_with_binary(binary, &orch.config_dir);
    let store = jj::project_store_dir(&orch.config_dir, &checkout);
    jj::ensure_project_store_with_default(&jj, &store, &checkout, Some("main")).unwrap();
    let read_branch = || get_db(db, "p");
    let record = |branch| {
        let tip = jj::fetch_origin_observation(&store, branch)
            .unwrap()
            .unwrap();
        jj::record_default_origin_observation(&jj, &store, branch, &tip).unwrap();
    };
    let publish = |branch, bytes| {
        std::fs::create_dir_all(publisher.join(".cairn")).unwrap();
        std::fs::write(publisher.join(".cairn/config.yaml"), bytes).unwrap();
        git_stdout(&publisher, &["add", ".cairn"]);
        git_stdout(&publisher, &["commit", "-qm", "config"]);
        git_stdout(&publisher, &["push", "-q", "origin", branch]);
    };
    let assert_branch = |branch: &str, row: DbProject| {
        assert_eq!(row.default_branch.as_deref(), Some(branch));
    };

    record("main");
    reconcile_default_branches(&orch).await;
    assert_branch("main", read_branch().await.unwrap().unwrap());
    publish("main", "defaultBranch: release\n");
    record("main");
    reconcile_default_branches(&orch).await;
    assert_branch("main", read_branch().await.unwrap().unwrap());

    git_stdout(&publisher, &["switch", "-qc", "release"]);
    publish("release", "defaultBranch: main\n");
    record("release");
    reconcile_default_branches(&orch).await;
    assert_branch("main", read_branch().await.unwrap().unwrap());

    publish("release", "defaultBranch: [broken]\n");
    record("release");
    reconcile_default_branches(&orch).await;
    assert_branch("main", read_branch().await.unwrap().unwrap());

    publish("release", "defaultBranch: release\n");
    record("release");
    reconcile_default_branches(&orch).await;
    assert_branch("release", read_branch().await.unwrap().unwrap());

    git_stdout(&publisher, &["switch", "-qc", "next"]);
    publish("next", "# no default declaration\n");
    record("next");
    git_stdout(&publisher, &["switch", "-q", "release"]);
    publish("release", "defaultBranch: next\n");
    let stale = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
        db,
        &orch.config_dir,
        "p",
    )
    .await
    .unwrap();
    let guard = orch
        .acquire_jj_store_lock(
            &store,
            cairn_core::internal::orchestrator::StoreLockClass::Background,
            "record test origin",
        )
        .await;
    let before = announced();
    reconcile_recorded_default_branch(&orch, db, "p", "release", &guard).await;
    assert_branch("release", read_branch().await.unwrap().unwrap());
    assert_eq!(announced(), before, "nothing was recorded");
    record("release");
    reconcile_recorded_default_branch(&orch, db, "p", "release", &guard).await;
    assert_branch("next", read_branch().await.unwrap().unwrap());
    assert_eq!(announced(), before + 1, "commit and row change once");
    record("release");
    reconcile_recorded_default_branch(&orch, db, "p", "release", &guard).await;
    assert_eq!(announced(), before + 1, "another branch is not in force");

    git_stdout(&publisher, &["switch", "-q", "next"]);
    publish("next", "setupCommands: [");
    git_stdout(&checkout, &["fetch", "-q", "origin"]);
    let import = || {
        let (jj, store) = (jj.clone(), store.clone());
        move || jj::import_git(&jj, &store)
    };
    let (guard, ()) = bracket_store_mutation(&orch, guard, db.clone(), "p", import())
        .await
        .unwrap();
    assert_eq!(
        jj::recorded_default_base(&store, "next").unwrap().commit,
        git_stdout(&publisher, &["rev-parse", "HEAD"])
    );
    assert_eq!(announced(), before + 2, "a plain import moved the record");
    let (guard, ()) = bracket_store_mutation(&orch, guard, db.clone(), "p", import())
        .await
        .unwrap();
    reconcile_recorded_default_branch(&orch, db, "p", "next", &guard).await;
    assert_eq!(announced(), before + 2, "the record did not move again");
    assert!(
        compare_and_set_default_branch(&orch, db, &stale, &guard, "main")
            .await
            .is_err()
    );
    assert_branch("next", read_branch().await.unwrap().unwrap());
    assert_eq!(git_stdout(&checkout, &["rev-parse", "HEAD"]), before_head);
    assert_eq!(
        git_stdout(&checkout, &["ls-files", "--stage"]),
        before_index
    );
    assert_eq!(
        std::fs::read_to_string(planted).unwrap(),
        "defaultBranch: planted\n"
    );
}

#[tokio::test]
async fn reconcile_default_branches_mirrors_a_declared_default() {
    let db = migrated_db().await;
    let local = tempdir().unwrap();
    std::fs::create_dir_all(local.path().join(".cairn")).unwrap();
    std::fs::write(
        local.path().join(".cairn/config.yaml"),
        "defaultBranch: develop\n",
    )
    .unwrap();
    create_db(
        &db,
        &FixedClock,
        &CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: Some("p3".to_string()),
            name: "p3".to_string(),
            key: "p3".to_string(),
            repo_path: local.path().to_string_lossy().to_string(),
        },
    )
    .await
    .unwrap();
    let emitter = Arc::new(cairn_core_base::services::testing::CapturingEmitter::new());
    let orch = orchestrator_emitting(db, emitter.clone());

    reconcile_default_branches(&orch).await;
    let after = get_db(&orch.db.local, "p3").await.unwrap().unwrap();
    assert_eq!(after.default_branch.as_deref(), Some("develop"));
    reconcile_default_branches(&orch).await;
    assert_eq!(
        emitter.events_named("config-changed"),
        [serde_json::json!({"entity_type": "project_settings", "project_id": "p3"})]
    );
}

#[tokio::test]
async fn reconcile_default_branches_ignores_checked_out_branch_fallback() {
    let db = migrated_db().await;
    let repo = tempdir().unwrap();
    run_git(&["init", "-q", "-b", "feature"], repo.path()).unwrap();
    run_git(&["config", "user.email", "t@e.com"], repo.path()).unwrap();
    run_git(&["config", "user.name", "T"], repo.path()).unwrap();
    std::fs::write(repo.path().join("f.txt"), "x\n").unwrap();
    run_git(&["add", "-A"], repo.path()).unwrap();
    run_git(&["commit", "-q", "-m", "init"], repo.path()).unwrap();
    let repo_path = repo.path().to_string_lossy().to_string();

    assert_eq!(
        detect_default_branch_with_source(repo.path()),
        Some(("feature".to_string(), DefaultBranchSource::CheckedOut))
    );

    create_db(
        &db,
        &FixedClock,
        &CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: Some("p2".to_string()),
            name: "P2".to_string(),
            key: "P2".to_string(),
            repo_path,
        },
    )
    .await
    .unwrap();

    let orch = orchestrator_over(db);
    reconcile_default_branches(&orch).await;
    let after = get_db(&orch.db.local, "p2").await.unwrap().unwrap();
    assert_eq!(
        after.default_branch.as_deref(),
        Some("main"),
        "the transient checkout branch must not be persisted as the default"
    );
}
