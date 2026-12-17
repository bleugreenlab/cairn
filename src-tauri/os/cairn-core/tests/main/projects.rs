use crate::common;

use cairn_core::models::CreateProject;
use cairn_core::projects::crud;
use cairn_core::CairnError;
use cairn_core_base::services::Clock;

struct FixedClock(i64);

impl Clock for FixedClock {
    fn now(&self) -> i64 {
        self.0
    }

    fn now_u64(&self) -> u64 {
        self.0 as u64
    }
}

fn create_input(id: &str, name: &str, key: &str, repo_path: &str) -> CreateProject {
    CreateProject {
        upstream: None,
        config_source: cairn_core::models::CreateProjectConfigSource::InTree,
        id: Some(id.to_string()),
        name: name.to_string(),
        key: key.to_string(),
        repo_path: repo_path.to_string(),
    }
}

#[tokio::test]
async fn create_detects_and_persists_repo_default_branch() {
    let (_temp, db) = common::migrated_db().await;

    let repo = tempfile::tempdir().unwrap();
    let repo_path = repo.path();
    let run = |args: &[&str]| {
        let status = std::process::Command::new("git")
            .args(args)
            .current_dir(repo_path)
            .status()
            .unwrap();
        assert!(status.success(), "git {:?} failed", args);
    };
    run(&["init", "-b", "develop"]);
    run(&["config", "user.email", "test@example.com"]);
    run(&["config", "user.name", "Test"]);
    run(&["commit", "--allow-empty", "-m", "init"]);

    let project = crud::create(
        &db,
        &FixedClock(1_700_000_000),
        create_input("proj-dev", "Dev", "DEV", &repo_path.to_string_lossy()),
        None,
        None,
        "test-device",
    )
    .await
    .unwrap();

    // The returned project and the stored row both reflect the real trunk,
    // not the hardcoded "main".
    assert_eq!(project.default_branch.as_deref(), Some("develop"));
    let stored = cairn_core_base::projects::crud::get_db(&db, "proj-dev")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.default_branch.as_deref(), Some("develop"));
}

#[tokio::test]
async fn update_timestamp_and_hidden_mutate_existing_project() {
    let (_temp, db) = common::migrated_db().await;
    cairn_core_base::projects::crud::create_db(
        &db,
        &FixedClock(1_700_000_000),
        &create_input("project-1", "Project", "PROJ", "/tmp/project"),
    )
    .await
    .unwrap();

    cairn_core_base::projects::crud::update_timestamp_db(
        &db,
        &FixedClock(1_700_000_500),
        "project-1",
    )
    .await
    .unwrap();
    cairn_core_base::projects::crud::set_hidden_db(&db, "project-1", true)
        .await
        .unwrap();

    let project = cairn_core_base::projects::crud::get_db(&db, "project-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(project.updated_at, 1_700_000_500);
    assert_eq!(project.hidden, 1);
}

#[tokio::test]
async fn delete_db_removes_project_and_reports_missing_project() {
    let (_temp, db) = common::migrated_db().await;
    cairn_core_base::projects::crud::create_db(
        &db,
        &FixedClock(1_700_000_000),
        &create_input("project-1", "Project", "PROJ", "/tmp/project"),
    )
    .await
    .unwrap();

    crud::delete_db(&db, "project-1", "test-device")
        .await
        .unwrap();
    assert!(cairn_core_base::projects::crud::get_db(&db, "project-1")
        .await
        .unwrap()
        .is_none());

    let error = crud::delete_db(&db, "project-1", "test-device")
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        CairnError::NotFound {
            entity: "project",
            ..
        }
    ));
}
