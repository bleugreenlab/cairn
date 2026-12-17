use super::*;
use cairn_core::internal::execution::teardown::{
    cleanup_issue_jobs, settle_issue_resources_for_test, TeardownReason, TeardownScope,
};

async fn insert_test_event(db: &LocalDb, id: &str, seq: i64, event_type: &str, data: &str) {
    insert_event(db, id, "run", seq, seq, event_type, data).await;
}

/// Resolving an issue archives its execution against the branch's live
/// range in the project's jj store, before the branch is deleted: the
/// sealed write and a read of its result become git coordinates and the
/// execution's pack is recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn issue_teardown_archives_against_the_live_branch() {
    use cairn_core::internal::storage::event_fixture::{
        assistant_read, assistant_write, render_targets, tool_result, write_result,
    };
    let Some(bin) = cairn_core::internal::jj::tests::jj_bin() else {
        eprintln!("skipping issue_teardown_archives_against_the_live_branch: jj not resolvable");
        return;
    };
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let workspaces = tempfile::tempdir().unwrap();
    cairn_core::internal::jj::tests::init_project(project.path());
    let jj = cairn_core::internal::jj::environment(&bin, home.path());
    let store = cairn_core::internal::jj::project_store_dir(home.path(), project.path());
    cairn_core::internal::jj::ensure_project_store(&jj, &store, project.path()).unwrap();
    let branch = "agent/archive-teardown";
    let node = workspaces.path().join("node");
    cairn_core::internal::jj::add_workspace(&jj, &store, &node, branch, "main", None).unwrap();
    std::fs::write(node.join("branch.rs"), "branch work\n").unwrap();
    // The files `assistant_write` targets: archival only rewrites a write
    // whose changes the sealed commit's diff can regenerate.
    std::fs::write(node.join("a.txt"), "HEAVYPAYLOADALPHA\n").unwrap();
    std::fs::write(node.join("c.txt"), "HEAVYPAYLOADNEWFILE\n").unwrap();
    cairn_core::internal::jj::seal(&jj, &node, "branch work", None).unwrap();
    let sealed = cairn_core::internal::jj::head_commit(&jj, &node).unwrap();

    let db = cairn_core::internal::storage::migrated_test_db("teardown-archival.db").await;
    db.execute_script(format!(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws','w',1,1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
           VALUES ('proj','ws','P','p','{repo}','main',1,1);
         INSERT INTO issues(id, project_id, number, title, status, completed_at, created_at, updated_at)
           VALUES ('issue','proj',1,'T','closed',5,1,5);
         INSERT INTO executions(id, recipe_id, status, started_at) VALUES ('exec','r','complete',1);
         INSERT INTO jobs(id, execution_id, project_id, issue_id, branch, base_branch, status, created_at, updated_at)
           VALUES ('job','exec','proj','issue','{branch}','main','complete',1,1);
         INSERT INTO runs(id, job_id, project_id, status, created_at, updated_at)
           VALUES ('run','job','proj','exited',1,1);
         INSERT INTO job_browsers(id,job_id,project_id,slug,webview_label,status,created_at,last_active_at)
           VALUES('node-browser','job','proj','node','node-view','running',1,1),
                 ('project-browser',NULL,'proj','project','project-view','running',1,1);",
        repo = project.path().display(),
    ))
    .await
    .unwrap();
    let renderer = crate::handlers::read::archived_file_renderer();
    db.set_archived_file_renderer(renderer);
    let stored = render_targets(renderer, &[("file:branch.rs", b"branch work\n")]);
    insert_test_event(&db, "a-w1", 1, "assistant", &assistant_write("w1")).await;
    insert_test_event(&db, "e-w1", 2, "tool_result", &write_result("w1", &sealed)).await;
    insert_test_event(
        &db,
        "a-r1",
        3,
        "assistant",
        &assistant_read("r1", &["file:branch.rs"]),
    )
    .await;
    insert_test_event(&db, "e-r1", 4, "tool_result", &tool_result("r1", &stored)).await;

    let search = std::sync::Arc::new(
        cairn_core::internal::storage::SearchIndex::open_or_create(home.path().join("search"))
            .unwrap(),
    );
    let db_state = std::sync::Arc::new(cairn_core::internal::db::DbState::new(
        std::sync::Arc::new(db),
        search,
    ));
    // Archival runs before the discarded branch is deleted; the mock git
    // client reports the branch already gone so deletion is a no-op.
    let mut git = cairn_core::internal::services::testing::MockGitClient::new();
    git.expect_branch_exists().returning(|_, _| Ok(false));
    let orch = cairn_core::internal::orchestrator::OrchestratorBuilder::new(
        db_state,
        std::sync::Arc::new(
            cairn_core::internal::services::testing::TestServicesBuilder::new()
                .with_git(git)
                .build(),
        ),
        home.path().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(bin.clone())
    .build();

    settle_issue_resources_for_test(
        &orch,
        "issue",
        0,
        cairn_core::transitions::Resolution::Closed,
    )
    .await;
    cleanup_issue_jobs(
        &orch,
        TeardownScope::Issue {
            issue_id: "issue".to_string(),
            generation: 0,
        },
        TeardownReason::Discarded,
    )
    .await
    .unwrap();

    let db = &orch.db.local;
    assert_eq!(
        db.query_all("SELECT id FROM job_browsers ORDER BY id", (), |row| row
            .text(0))
            .await
            .unwrap(),
        vec!["project-browser".to_string()],
        "normal issue resolution closes only node-scoped browsers"
    );
    assert_eq!(
        event_columns(db, "a-w1").await,
        (Some("gitcoord".to_string()), Some(sealed.clone())),
        "the sealed write is addressed by its commit"
    );
    assert_eq!(
        event_columns(db, "e-r1").await,
        (Some("gitcoord".to_string()), Some(sealed.clone())),
        "the read reproduces at the sealed tip"
    );
    let tip = db
        .query_one(
            "SELECT tip_sha FROM execution_history WHERE execution_id = 'exec'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(tip, sealed);
}
