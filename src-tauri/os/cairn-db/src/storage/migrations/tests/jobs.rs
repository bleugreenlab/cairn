use super::*;

#[tokio::test]
async fn clears_only_proven_stale_job_selections() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("job-selections.db"))
        .await
        .unwrap();
    db.execute_batch(
        r#"
            CREATE TABLE executions (id TEXT PRIMARY KEY, snapshot TEXT);
            CREATE TABLE jobs (
                id TEXT PRIMARY KEY, model TEXT, selection TEXT, execution_id TEXT,
                agent_config_id TEXT, thread_id TEXT, parent_job_id TEXT
            );
            INSERT INTO executions VALUES
                ('host', '{"agents":{"agent.v1":{"selection":{"model":"same","backend":"custom"}},"other":{"selection":{"model":"same","backend":"claude"}}}}'),
                ('unpinned', '{"agents":{"agent.v1":{}}}'),
                ('old_pin', '{"agents":{"agent.v1":{"selection":{"model":"old","backend":"claude"}}}}'),
                ('bad_snapshot', '{bad');
            "#,
    )
    .await
    .unwrap();

    let cases = [
        (
            "model_edit",
            Some("old"),
            "host",
            "agent.v1",
            true,
            false,
            true,
        ),
        (
            "recipe_model_edit",
            Some("old"),
            "host",
            "agent.v1",
            false,
            false,
            true,
        ),
        (
            "provider_edit",
            Some("same"),
            "host",
            "agent.v1",
            true,
            false,
            true,
        ),
        (
            "matching",
            Some("same"),
            "host",
            "other",
            true,
            false,
            false,
        ),
        (
            "different_agent",
            Some("same"),
            "host",
            "absent",
            true,
            false,
            false,
        ),
        (
            "recipe_provider",
            Some("same"),
            "host",
            "agent.v1",
            false,
            false,
            false,
        ),
        (
            "child_provider",
            Some("same"),
            "host",
            "agent.v1",
            true,
            true,
            false,
        ),
        (
            "unpinned",
            Some("same"),
            "unpinned",
            "agent.v1",
            true,
            false,
            false,
        ),
        (
            "old_pin",
            Some("same"),
            "old_pin",
            "agent.v1",
            true,
            false,
            false,
        ),
        ("no_job_model", None, "host", "agent.v1", true, false, false),
        (
            "bad_snapshot",
            Some("same"),
            "bad_snapshot",
            "agent.v1",
            true,
            false,
            false,
        ),
    ];
    let selection =
        r#"{"chosen":{"model":"same","backend":"claude"},"extras":{"reasoningEffort":"medium"}}"#;
    for (id, model, execution, agent, thread, child, _) in cases {
        db.execute(
            "INSERT INTO jobs VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            (
                id,
                model,
                selection,
                execution,
                agent,
                thread.then_some("thread"),
                child.then_some("parent"),
            ),
        )
        .await
        .unwrap();
    }

    let migration = &TURSO_MIGRATIONS[migration_position("clear_stale_job_selections")];
    db.execute_batch(migration.sql()).await.unwrap();
    for (id, model, _, _, _, _, cleared) in cases {
        let actual = db
            .query_one(
                "SELECT model, selection FROM jobs WHERE id = ?1",
                (id,),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            actual,
            (
                model.map(str::to_owned),
                (!cleared).then(|| selection.to_owned())
            ),
            "{id}"
        );
    }
}

#[tokio::test]
async fn snapshot_child_wakes_are_retired_without_touching_deliberate_rows() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("retire-child-wakes.turso.db"))
        .await
        .unwrap();
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.version != "0130")
        .copied()
        .collect::<Vec<_>>();
    MigrationRunner::new(before).run(&db).await.unwrap();
    const DEFAULT_KINDS: &str = r#"["message","permission","question","resolved","review"]"#;
    db.execute_script(format!(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project', 'default', 'Project', 'PRJ', '/repo', 1, 1);
             INSERT INTO jobs (id, project_id, status, created_at, updated_at)
             VALUES ('stale', 'project', 'complete', 1, 1), ('live', 'project', 'running', 2, 2);
             INSERT INTO wake_subscriptions
               (id, job_id, source_kind, source_ref, fact_kinds_json, state, created_by, created_at, updated_at, one_shot)
             VALUES
               ('seeded', 'stale', 'issue', 'cairn://p/PRJ/2', '{DEFAULT_KINDS}', 'active', 'system', 1, 1, 0),
               ('muted-seed', 'stale', 'issue', 'cairn://p/PRJ/3', '{DEFAULT_KINDS}', 'muted', 'system', 1, 1, 0),
               ('refused-seed', 'stale', 'issue', 'cairn://p/PRJ/5', '{DEFAULT_KINDS}', 'unsubscribed', 'system', 1, 1, 0),
               ('agent-muted', 'live', 'issue', 'cairn://p/PRJ/6', NULL, 'muted', 'agent', 1, 1, 0),
               ('agent-watch', 'live', 'issue', 'cairn://p/PRJ/4', NULL, 'active', 'agent', 1, 1, 0),
               ('job-default', 'live', 'user', NULL, NULL, 'active', 'system', 1, 1, 0),
               ('terminal', 'live', 'process', 'cairn://p/PRJ/4/1/builder/terminal/dev', '[\"terminal_exit\"]', 'active', 'system', 1, 1, 1);"
    ))
    .await
    .unwrap();

    let retirement = TURSO_MIGRATIONS
        .iter()
        .filter(|migration| migration.version == "0130")
        .copied()
        .collect::<Vec<_>>();
    assert_eq!(
        MigrationRunner::new(retirement).run(&db).await.unwrap(),
        vec!["0130_retire_snapshot_child_wakes".to_string()]
    );

    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM wake_subscriptions WHERE id IN ('seeded', 'muted-seed')"
        )
        .await
        .unwrap(),
        0,
        "every snapshot default that would keep the job watching is gone, \
         muted included"
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM wake_subscriptions
                 WHERE id IN ('refused-seed', 'agent-muted', 'agent-watch', 'job-default', 'terminal')"
        )
        .await
        .unwrap(),
        5,
        "suppressing refusals, deliberate rows, and non-derivable sources survive"
    );
}

#[tokio::test]
async fn invalid_job_worktree_paths_are_cleared() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("invalid-worktree-paths.turso.db"))
        .await
        .unwrap();
    let before_0104 = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.version != "0104")
        .copied()
        .collect::<Vec<_>>();
    MigrationRunner::new(before_0104).run(&db).await.unwrap();
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project', 'default', 'Project', 'PRJ', '/repo', 1, 1);
             INSERT INTO jobs (id, project_id, status, worktree_path, branch, created_at, updated_at)
             VALUES ('root', 'project', 'complete', '/', 'agent/root', 1, 1),
                    ('empty', 'project', 'complete', '  ', 'agent/empty', 1, 1),
                    ('valid', 'project', 'complete', '/managed/worktree', 'agent/valid', 1, 1);",
    )
    .await
    .unwrap();

    let cleanup = TURSO_MIGRATIONS
        .iter()
        .filter(|migration| migration.version == "0104")
        .copied()
        .collect::<Vec<_>>();
    assert_eq!(
        MigrationRunner::new(cleanup).run(&db).await.unwrap(),
        vec!["0104_clear_invalid_job_worktree_paths".to_string()]
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM jobs WHERE id IN ('root', 'empty') AND worktree_path IS NULL AND branch IS NULL"
        )
        .await
        .unwrap(),
        2
    );
    assert_eq!(
        db.query_text("SELECT worktree_path FROM jobs WHERE id = 'valid'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("/managed/worktree")
    );
}

#[tokio::test]
async fn virtual_coordinates_preserve_job_and_reconcile_state() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("virtual-coordinates.turso.db"))
        .await
        .unwrap();
    let before_0118 = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.version != "0118")
        .copied()
        .collect::<Vec<_>>();
    MigrationRunner::new(before_0118).run(&db).await.unwrap();
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project', 'default', 'Project', 'PRJ', '/repo', 1, 1);
             INSERT INTO jobs (
                 id, project_id, status, worktree_path, owns_ephemeral_worktree,
                 branch, base_branch, base_commit, created_at, updated_at
             ) VALUES (
                 'job', 'project', 'running', '/legacy/job', 1,
                 'agent/job', 'main', 'base-sha', 1, 1
             );
             INSERT INTO jj_reconcile_intents (
                 id, project_id, store_path, target_branch, destination_commit,
                 created_at, updated_at
             ) VALUES ('intent', 'project', '/store', 'main', 'destination-sha', 1, 1);
             INSERT INTO jj_reconcile_items (
                 intent_id, bookmark, workspace_path, observed_tip, workspace_lineage,
                 status, updated_at
             ) VALUES ('intent', 'agent/job', '/legacy/job', 'observed-sha', 'lineage', 'pending', 1);",
    )
    .await
    .unwrap();

    let migration = TURSO_MIGRATIONS
        .iter()
        .filter(|migration| migration.version == "0118")
        .copied()
        .collect::<Vec<_>>();
    assert_eq!(
        MigrationRunner::new(migration).run(&db).await.unwrap(),
        vec!["0118_virtual_reconcile_coordinates".to_string()]
    );
    assert_eq!(
        db.query_text(
            "SELECT branch || '|' || base_branch || '|' || base_commit FROM jobs WHERE id = 'job'",
            (),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("agent/job|main|base-sha")
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM pragma_table_info('jobs') WHERE name IN ('worktree_path', 'owns_ephemeral_worktree')",
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        db.query_text(
            "SELECT bookmark || '|' || observed_tip || '|' || status FROM jj_reconcile_items WHERE intent_id = 'intent'",
            (),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("agent/job|observed-sha|pending")
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM pragma_table_info('jj_reconcile_items') WHERE name IN ('workspace_path', 'workspace_lineage')",
        )
        .await
        .unwrap(),
        0
    );
}

#[tokio::test]
async fn backfill_closes_only_the_sessions_something_replaced() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("close-replaced-sessions.turso.db"))
        .await
        .unwrap();
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.version != "0224")
        .copied()
        .collect::<Vec<_>>();
    MigrationRunner::new(before).run(&db).await.unwrap();
    db.execute_script(
        "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','default','Cairn','cairn','/tmp/cairn',1,1);
            INSERT INTO jobs(id, project_id, status, created_at, updated_at)
              VALUES('j','p','failed',1,1);
            -- `replaced_by_id` and `jobs.current_session_id` are enforced
            -- references, so the lineage seeds newest-first and the job adopts
            -- its head afterwards.
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
              VALUES('s5','j','codex','open',5,41,41);
            INSERT INTO sessions(id, job_id, backend, status, replaced_by_id,
                                 sequence, created_at, updated_at)
              VALUES('s4','j','codex','open','s5',4,31,40);
            INSERT INTO sessions(id, job_id, backend, status, terminal_reason, replaced_by_id,
                                 sequence, created_at, closed_at, updated_at)
              VALUES('s3','j','codex','closed','provider_silence_already_terminal_reconciled',
                     's4',3,1,30,30);
            UPDATE jobs SET current_session_id='s5' WHERE id='j';
            ",
    )
    .await
    .unwrap();

    MigrationRunner::new(vec![
        TURSO_MIGRATIONS[migration_position("close_replaced_sessions")],
    ])
    .run(&db)
    .await
    .unwrap();

    assert_eq!(
        query_text(
            &db,
            "SELECT status || ' ' || terminal_reason FROM sessions WHERE id='s4'"
        )
        .await
        .unwrap(),
        "closed rotated",
        "a session something replaced can never take another turn"
    );
    assert_eq!(
        query_i64(&db, "SELECT closed_at FROM sessions WHERE id='s4'")
            .await
            .unwrap(),
        40,
        "a backfilled close dates from the replacement, not from the migration"
    );
    assert_eq!(
        query_text(&db, "SELECT terminal_reason FROM sessions WHERE id='s3'")
            .await
            .unwrap(),
        "provider_silence_already_terminal_reconciled",
        "a row that already recorded why it died keeps that reason"
    );
    assert_eq!(
        query_text(&db, "SELECT status FROM sessions WHERE id='s5'")
            .await
            .unwrap(),
        "open",
        "the job's current session is not replaced, so the backfill leaves it alone — \
         a terminal job is not evidence its conversation is unusable"
    );
}
