use cairn_common::identity::PrincipalRef;
use cairn_core::config::library::{test_support, LibraryKind};
use cairn_core_base::{db::DbState, storage::LocalDb};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempDir;

pub struct Fixture {
    pub _temp: TempDir,
    pub dbs: DbState,
    pub workspace: PathBuf,
    pub repo: PathBuf,
}

pub const PROJECT: &str = "local-trust-project";

pub fn operator() -> PrincipalRef {
    PrincipalRef::Machine {
        device_id: "desk-1".to_string(),
    }
}

pub fn agent(models: &str, prompt: &str) -> String {
    format!("---\nname: helper\ndescription: d\nmodels: [{models}]\n---\n\n{prompt}")
}

pub async fn fixture() -> Fixture {
    let temp = TempDir::new().unwrap();
    let workspace = temp.path().join("home");
    let repo = temp.path().join("repo");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&repo).unwrap();
    let db = Arc::new(
        LocalDb::open_migrated_for_test(temp.path().join("cairn.db"))
            .await
            .unwrap(),
    );
    db.execute(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
         VALUES (?1, 'default', 'Trust', 'trust', ?2, 'main', 1, 1)",
        (PROJECT, repo.to_string_lossy().to_string()),
    )
    .await
    .unwrap();
    let index = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(temp.path().join("index")).unwrap(),
    );
    let dbs = DbState::new(db, index);
    Fixture {
        _temp: temp,
        dbs,
        workspace,
        repo,
    }
}

impl Fixture {
    pub fn write_agent(&self, models: &str, prompt: &str) {
        test_support::write_item(
            &test_support::project_root(&self.repo),
            LibraryKind::Agent,
            "helper",
            &agent(models, prompt),
        );
    }
}

pub fn git(repo: &Path, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .args([
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@local.invalid",
        ])
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(output.status.success(), "git {args:?}: {output:?}");
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}
