use cairn_core::sessions::queries::*;

#[tokio::test]
async fn account_repin_compare_and_set_preserves_the_first_concurrent_winner() {
    let db = cairn_core_base::storage::migrated_test_db("session-account-repin-cas.db").await;
    db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at)
               VALUES ('ws', 'Workspace', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('proj', 'ws', 'Project', 'proj', '/tmp/proj', 1, 1);
             INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at)
               VALUES ('job', 'proj', 'running', 'session', 1, 1);
             INSERT INTO sessions(id, job_id, backend, account_id, status, sequence, created_at, updated_at)
               VALUES ('session', 'job', 'claude', 'account-a', 'open', 1, 1, 1);",
        )
        .await
        .expect("seed a pinned provider session");

    assert!(
        compare_and_set_account_id(&db, "session", "account-a", "account-b")
            .await
            .expect("first replacement wins")
    );
    assert!(
        !compare_and_set_account_id(&db, "session", "account-a", "account-c")
            .await
            .expect("stale replacement loses")
    );
    assert_eq!(
        get(&db, "session")
            .await
            .expect("read durable winner")
            .account_id
            .as_deref(),
        Some("account-b")
    );
}

#[tokio::test]
async fn unconfirmed_spawned_launch_needs_a_crashed_run_that_spawned() {
    let db = cairn_core_base::storage::migrated_test_db("session-unconfirmed-launch.db").await;
    db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at)
               VALUES ('ws', 'Workspace', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('proj', 'ws', 'Project', 'proj', '/tmp/proj', 1, 1);
             INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at)
               VALUES ('job', 'proj', 'running', 'spawned', 1, 1);
             INSERT INTO sessions(id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
               VALUES ('spawned', 'job', 'claude', NULL, 'open', 24, 1, 1),
                      ('never-spawned', 'job', 'claude', NULL, 'open', 1, 1, 1),
                      ('still-live', 'job', 'claude', NULL, 'open', 1, 1, 1),
                      ('confirmed', 'job', 'claude', 'native', 'open', 1, 1, 1),
                      ('closed', 'job', 'claude', NULL, 'closed', 1, 1, 1);
             INSERT INTO runs(id, job_id, session_id, status, started_at, created_at, updated_at)
               VALUES ('r-spawned', 'job', 'spawned', 'crashed', 5, 1, 1),
                      ('r-spawned-2', 'job', 'spawned', 'crashed', 6, 1, 1),
                      ('r-prep', 'job', 'never-spawned', 'crashed', NULL, 1, 1),
                      ('r-live', 'job', 'still-live', 'live', 5, 1, 1),
                      ('r-confirmed', 'job', 'confirmed', 'crashed', 5, 1, 1),
                      ('r-closed', 'job', 'closed', 'crashed', 5, 1, 1);",
        )
        .await
        .expect("seed sessions across the predicate's edges");

    for (session, expected) in [
        ("spawned", true),
        ("never-spawned", false),
        ("still-live", false),
        ("confirmed", false),
        ("missing", false),
    ] {
        assert_eq!(
            session_has_unconfirmed_spawned_launch(&db, session)
                .await
                .expect("read the mark"),
            expected,
            "{session}"
        );
    }

    assert_eq!(
        list_unconfirmed_spawned_launch_sessions(&db)
            .await
            .expect("list marked sessions"),
        vec![UnconfirmedLaunchSession {
            job_id: Some("job".to_string()),
            session_id: "spawned".to_string(),
            backend: "claude".to_string(),
            crashed_spawned_runs: 2,
            sequence: 24,
        }]
    );
}
