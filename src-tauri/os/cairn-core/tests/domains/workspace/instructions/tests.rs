use cairn_core::internal::workspace::instructions::*;
use std::process::Command;
use std::sync::{Mutex, OnceLock};

fn env_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(())).lock().unwrap()
}

fn clear_env() {
    std::env::remove_var("CAIRN_HOME");
}

fn git(repo: &std::path::Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .args(args)
        .current_dir(repo)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

fn init_repo(repo: &std::path::Path) {
    git(repo, &["init", "-b", "main"]);
    git(repo, &["commit", "--allow-empty", "-m", "initial"]);
}

#[test]
fn reads_present_workspace_instructions_from_cairn_home() {
    let _guard = env_lock();
    clear_env();
    let dir = tempfile::tempdir().unwrap();
    std::env::set_var("CAIRN_HOME", dir.path());
    std::fs::write(dir.path().join("AGENTS.md"), "\n  workspace doctrine\n\n").unwrap();

    assert_eq!(
        read_workspace_instructions(),
        Some("workspace doctrine".to_string())
    );

    clear_env();
}

#[test]
fn absent_workspace_instructions_are_noop() {
    let _guard = env_lock();
    clear_env();
    let dir = tempfile::tempdir().unwrap();
    std::env::set_var("CAIRN_HOME", dir.path());

    assert_eq!(read_workspace_instructions(), None);

    clear_env();
}

#[test]
fn empty_workspace_instructions_are_noop() {
    let _guard = env_lock();
    clear_env();
    let dir = tempfile::tempdir().unwrap();
    std::env::set_var("CAIRN_HOME", dir.path());
    std::fs::write(dir.path().join("AGENTS.md"), "  \n\t\n").unwrap();

    assert_eq!(read_workspace_instructions(), None);

    clear_env();
}

struct StoreFixture {
    _root: tempfile::TempDir,
    orch: cairn_core::internal::orchestrator::Orchestrator,
}

const BASE_DOCTRINE: &str = "base doctrine: the map on main";

const BRANCH_DOCTRINE: &str = "branch doctrine: the map as the builder rewrote it";

const LINKED_DOCTRINE: &str = "linked doctrine: the map AGENTS.md points at";

async fn store_fixture(bin: &str) -> StoreFixture {
    use cairn_core_base::jj::testing::{git, git_stdout, init_project};
    let root = tempfile::tempdir().unwrap();
    let repo = root.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    init_project(&repo);
    std::fs::write(repo.join("AGENTS.md"), format!("\n{BASE_DOCTRINE}\n")).unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-q", "-m", "map"]);
    git(&repo, &["checkout", "-q", "-b", "agent/rewrite"]);
    std::fs::write(repo.join("AGENTS.md"), BRANCH_DOCTRINE).unwrap();
    git(&repo, &["commit", "-q", "-am", "rewrite the map"]);
    git(&repo, &["checkout", "-q", "main"]);
    git(&repo, &["checkout", "-q", "-b", "agent/unmapped"]);
    git(&repo, &["rm", "-q", "AGENTS.md"]);
    git(&repo, &["commit", "-q", "-m", "drop the map"]);
    git(&repo, &["checkout", "-q", "main"]);
    git(&repo, &["checkout", "-q", "-b", "agent/linked"]);
    std::fs::create_dir_all(repo.join("docs")).unwrap();
    std::fs::write(repo.join("docs/MAP.md"), LINKED_DOCTRINE).unwrap();
    git(&repo, &["add", "docs/MAP.md"]);
    let link_file = root.path().join("link-target");
    std::fs::write(&link_file, "docs/./MAP.md").unwrap();
    let link = git_stdout(&repo, &["hash-object", "-w", link_file.to_str().unwrap()]);
    git(
        &repo,
        &[
            "update-index",
            "--cacheinfo",
            &format!("120000,{link},AGENTS.md"),
        ],
    );
    git(&repo, &["commit", "-q", "-m", "link the map"]);
    git(&repo, &["checkout", "-q", "-f", "main"]);
    std::fs::write(repo.join("AGENTS.md"), "host working tree, never read").unwrap();

    let db = cairn_core_base::storage::migrated_test_db("project-instructions.db").await;
    let repo_path = repo.to_string_lossy();
    db.execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
               VALUES('p','w','P','proj','{repo_path}','main',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',7,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('j-rewrite','p','i','e','running','builder','rewriter','agent/rewrite','main',1,1),
                     ('j-unmapped','p','i','e','running','builder','unmapper','agent/unmapped','main',1,1),
                     ('j-lost','p','i','e','running','builder','loser','agent/lost','main',1,1),
                     ('j-linked','p','i','e','running','builder','linker','agent/linked','main',1,1),
                     ('j-thread','p',NULL,NULL,'running','thread','thread',NULL,NULL,1,1);
             INSERT INTO runs(id,issue_id,project_id,job_id,status,created_at,updated_at)
               VALUES('run-rewrite','i','p','j-rewrite','running',1,1),
                     ('run-unmapped','i','p','j-unmapped','running',1,1),
                     ('run-lost','i','p','j-lost','running',1,1),
                     ('run-linked','i','p','j-linked','running',1,1),
                     ('run-thread',NULL,'p','j-thread','running',1,1);"
        ))
        .await
        .unwrap();

    let config_dir = root.path().join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let search = std::sync::Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(config_dir.join("search")).unwrap(),
    );
    let orch = cairn_core::internal::orchestrator::Orchestrator::builder(
        std::sync::Arc::new(cairn_core_base::db::DbState::new(
            std::sync::Arc::new(db),
            search,
        )),
        std::sync::Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(bin.to_string())
    .build();
    crate::common::unit_test_defaults(&orch);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
    cairn_core_base::jj::ensure_project_store(&jj, &store, &repo).unwrap();
    StoreFixture { _root: root, orch }
}

#[tokio::test(flavor = "multi_thread")]
async fn project_instructions_are_read_from_the_store_at_the_runs_coordinate() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fx = store_fixture(&bin).await;
    let read = |run: &'static str| {
        let orch = fx.orch.clone();
        async move {
            tokio::task::spawn_blocking(move || project_instructions_for_launch(&orch, run))
                .await
                .unwrap()
        }
    };

    assert_eq!(read("run-rewrite").await.as_deref(), Some(BRANCH_DOCTRINE));
    assert_eq!(read("run-thread").await.as_deref(), Some(BASE_DOCTRINE));
    let thread = read_project_instructions(&fx.orch, "run-thread")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(thread.rev, "main");
    assert_eq!(
        read_project_instructions(&fx.orch, "run-unmapped").await,
        Ok(None)
    );
    assert_eq!(read("run-unmapped").await, None);
    assert_eq!(read("run-linked").await.as_deref(), Some(LINKED_DOCTRINE));
    assert!(read_project_instructions(&fx.orch, "run-lost")
        .await
        .is_err());
    assert_eq!(read("run-lost").await, None);
}

#[test]
fn a_link_resolves_within_the_repository_or_not_at_all() {
    assert_eq!(
        link_target_for_test("AGENTS.md", "CLAUDE.md").unwrap(),
        "CLAUDE.md"
    );
    assert_eq!(
        link_target_for_test("docs/AGENTS.md", "../map/./MAP.md\n").unwrap(),
        "map/MAP.md"
    );
    assert!(link_target_for_test("AGENTS.md", "../outside.md").is_err());
    assert!(link_target_for_test("AGENTS.md", "/etc/passwd").is_err());
}

#[test]
fn editor_read_treats_missing_and_whitespace_only_as_empty() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(read_instructions_for_editor(dir.path()).unwrap(), "");
    std::fs::write(dir.path().join("AGENTS.md"), " \n\t").unwrap();
    assert_eq!(read_instructions_for_editor(dir.path()).unwrap(), "");
}

#[test]
fn project_save_commits_only_agents_file_once_and_unchanged_save_is_noop() {
    let dir = tempfile::tempdir().unwrap();
    init_repo(dir.path());
    assert!(!save_instructions(dir.path(), "", false).unwrap());
    assert!(!dir.path().join("AGENTS.md").exists());
    assert_eq!(git(dir.path(), &["rev-list", "--count", "HEAD"]), "1");

    std::fs::write(dir.path().join("unrelated.txt"), "staged").unwrap();
    git(dir.path(), &["add", "unrelated.txt"]);

    assert!(save_instructions(dir.path(), "# Project\n", false).unwrap());
    assert_eq!(git(dir.path(), &["rev-list", "--count", "HEAD"]), "2");
    assert_eq!(
        git(
            dir.path(),
            &["diff-tree", "--no-commit-id", "--name-only", "-r", "HEAD"]
        ),
        "AGENTS.md"
    );
    assert!(git(dir.path(), &["diff", "--cached", "--name-only"]).contains("unrelated.txt"));

    assert!(!save_instructions(dir.path(), "# Project\n", false).unwrap());
    assert_eq!(git(dir.path(), &["rev-list", "--count", "HEAD"]), "2");
}
