use cairn_core::internal::orchestrator::catch_up::*;
use cairn_core_base::storage::LocalDb;
use std::path::Path;

#[test]
fn a_merge_note_names_the_merge_the_range_and_review_hits_first() {
    let merged = cairn_core_base::jj::MergedCatchUp {
        merge: "m".into(),
        old_base: "a".into(),
        new_base: "b".into(),
        resolved: false,
    };
    let hits = vec!["src/authorization/policy.rs".to_string()];
    let others = vec!["README.md".to_string()];
    let note = merge_note("agent/x", "main", &merged, &hits, &others);
    assert!(note.contains("Merge commit m"));
    assert!(note.contains("a..b"));
    let hit = note.find("src/authorization/policy.rs").unwrap();
    let other = note.find("README.md").unwrap();
    assert!(hit < other, "review paths come first: {note}");
}

#[test]
fn review_globs_match_whole_paths_by_directory_level() {
    let globs = vec![
        "src-tauri/os/cairn-core/src/authorization/**".to_string(),
        "src-tauri/os/cairn-sandbox/".to_string(),
        "*.toml".to_string(),
    ];
    let paths: Vec<String> = [
        "src-tauri/os/cairn-core/src/authorization/policy.rs",
        "src-tauri/os/cairn-core/src/authorization/nested/deep.rs",
        "src-tauri/os/cairn-sandbox/src/lib.rs",
        "src-tauri/os/cairn-resources/src/rebase.rs",
        "Cargo.toml",
        "src-tauri/Cargo.toml",
    ]
    .iter()
    .map(|path| path.to_string())
    .collect();
    assert_eq!(
        review_path_hits(&globs, &paths),
        vec![
            "src-tauri/os/cairn-core/src/authorization/policy.rs".to_string(),
            "src-tauri/os/cairn-core/src/authorization/nested/deep.rs".to_string(),
            "src-tauri/os/cairn-sandbox/src/lib.rs".to_string(),
            "Cargo.toml".to_string(),
        ]
    );
    assert!(review_path_hits(&[], &paths).is_empty());
}

async fn seeded_db(name: &str) -> LocalDb {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
               VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'main', 1, 1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('issue-1', 'proj-1', 1, 'Issue', 'active', 1, 1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('exec-1', 'recipe-default', 'issue-1', 'proj-1', 'running', 1, 1);
             INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, base_branch, uri_segment, created_at, updated_at)
               VALUES ('job-1', 'exec-1', 'node', 'issue-1', 'proj-1', 'running', 'agent/one', 'main', 'builder', 1, 1);",
        )
        .await
        .unwrap();
    db
}

async fn set_mode(db: &LocalDb) -> CatchUpMode {
    set(
        db,
        SetCatchUpMode {
            project_id: "proj-1",
            store: Path::new("/store"),
            bookmark: "agent/one",
            job_id: "job-1",
            actor: "operator (approved e1)",
            review_paths: &["src/authorization/**".to_string()],
            reviewed_through: "base0",
        },
    )
    .await
    .unwrap()
}

async fn kinds(db: &LocalDb) -> Vec<String> {
    recent_events(db, "proj-1", Path::new("/store"), "agent/one", 20)
        .await
        .unwrap()
        .into_iter()
        .rev()
        .map(|event| event.kind)
        .collect()
}

#[tokio::test]
async fn a_mode_is_set_reviewed_and_listed_and_names_one_bookmark() {
    let db = seeded_db("catch-up-set.db").await;
    let mode = set_mode(&db).await;
    let store = Path::new("/store");
    assert_eq!(
        mode_for(&db, "proj-1", store, "agent/one").await.unwrap(),
        Some(mode.clone())
    );
    assert_eq!(
        mode_for(&db, "proj-1", store, "agent/other").await.unwrap(),
        None,
        "the mode covers one bookmark"
    );
    mark_reviewed(&db, &mode, "base1", "cairn://p/proj/1/1/builder")
        .await
        .unwrap();
    let reviewed = mode_for(&db, "proj-1", store, "agent/one")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reviewed.reviewed_through, "base1");
    assert_eq!(reviewed.reviewed_by, "cairn://p/proj/1/1/builder");
    assert_eq!(
        reviewed.review_paths,
        vec!["src/authorization/**".to_string()]
    );
    assert_eq!(kinds(&db).await, vec!["set", "reviewed"]);

    assert!(clear(&db, "proj-1", store, "agent/one", "operator", "done")
        .await
        .unwrap());
    assert_eq!(
        mode_for(&db, "proj-1", store, "agent/one").await.unwrap(),
        None
    );
    assert_eq!(kinds(&db).await, vec!["set", "reviewed", "cleared"]);
}

#[tokio::test]
async fn a_mode_expires_lazily_when_the_issue_resolves_or_the_branch_lands() {
    let db = seeded_db("catch-up-expiry.db").await;
    let store = Path::new("/store");
    set_mode(&db).await;
    db.execute_script("UPDATE issues SET status = 'closed' WHERE id = 'issue-1';")
        .await
        .unwrap();
    assert_eq!(
        mode_for(&db, "proj-1", store, "agent/one").await.unwrap(),
        None
    );
    assert_eq!(kinds(&db).await, vec!["set", "expired"]);

    db.execute_script("UPDATE issues SET status = 'active' WHERE id = 'issue-1';")
        .await
        .unwrap();
    set_mode(&db).await;
    db.execute_script(
            "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
               VALUES ('mr-1', 'job-1', 'proj-1', 'issue-1', 'PR', 'agent/one', 'main', 'merged', 1, 1);",
        )
        .await
        .unwrap();
    assert!(mode_for(&db, "proj-1", store, "agent/one")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn resolving_the_issue_ends_the_mode_in_its_transaction() {
    let db = seeded_db("catch-up-issue.db").await;
    set_mode(&db).await;
    let later = now() + 1;
    db.write(|conn| {
        Box::pin(async move { clear_for_issue_conn(conn, "issue-1", "merged", later).await })
    })
    .await
    .unwrap();
    assert_eq!(
        mode_for(&db, "proj-1", Path::new("/store"), "agent/one")
            .await
            .unwrap(),
        None
    );
    assert_eq!(kinds(&db).await, vec!["set", "cleared"]);
}

#[test]
fn malformed_review_globs_are_refused() {
    assert!(validate_review_paths(&["src/[".to_string()]).is_err());
    assert!(validate_review_paths(&[" ".to_string()]).is_err());
    assert!(validate_review_paths(&["src/**".to_string()]).is_ok());
}
