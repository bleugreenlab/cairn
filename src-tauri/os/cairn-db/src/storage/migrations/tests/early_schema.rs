use super::*;

#[tokio::test]
async fn uri_segment_backfill_handles_natural_suffix_collisions() {
    let temp = tempdir().unwrap();
    let path = temp.keep().join("cairn-uri-collision.db");
    let db = LocalDb::open_unsynced_for_test(path).await.unwrap();
    MigrationRunner::new(TURSO_MIGRATIONS[..5].to_vec())
        .run(&db)
        .await
        .unwrap();

    db.execute_script(
        "
            INSERT OR IGNORE INTO workspaces(id, name, created_at, updated_at)
             VALUES ('default', 'Default', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-1', 'default', 'Project', 'PROJ', '/tmp/project', 1, 1);
            INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
             VALUES ('issue-1', 'project-1', 1, 'Issue', 1, 1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-1', 'recipe-1', 'issue-1', 'project-1', 'running', 1, 1);
            INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at)
             VALUES ('parent-1', 'exec-1', 'parent', 'issue-1', 'project-1', 'Parent', 'running', 1, 1);
            INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at)
             VALUES ('unsafe-parent', 'exec-1', 'unsafe', 'issue-1', 'project-1', 'Build / Test?#', 'running', 2, 2);
            INSERT INTO jobs(id, execution_id, parent_job_id, issue_id, project_id, node_name, status, task_index, created_at, updated_at)
             VALUES ('task-1', 'exec-1', 'parent-1', 'issue-1', 'project-1', 'Explore', 'running', 0, 3, 3);
            INSERT INTO jobs(id, execution_id, parent_job_id, issue_id, project_id, node_name, status, task_index, created_at, updated_at)
             VALUES ('task-2', 'exec-1', 'parent-1', 'issue-1', 'project-1', 'Explore', 'running', 1, 4, 4);
            INSERT INTO jobs(id, execution_id, parent_job_id, issue_id, project_id, node_name, status, task_index, created_at, updated_at)
             VALUES ('task-3', 'exec-1', 'parent-1', 'issue-1', 'project-1', 'Explore 2', 'running', 2, 5, 5);
            INSERT INTO chats(id, project_id, status, created_at, updated_at)
             VALUES ('chat-1', 'project-1', 'running', 6, 6);
            INSERT INTO chats(id, project_id, status, created_at, updated_at)
             VALUES ('chat-2', 'project-1', 'running', 7, 7);
            ",
    )
    .await
    .unwrap();

    MigrationRunner::new(vec![TURSO_MIGRATIONS[5]])
        .run(&db)
        .await
        .unwrap();

    assert_eq!(
        query_text(&db, "SELECT uri_segment FROM jobs WHERE id = 'parent-1'")
            .await
            .unwrap(),
        "parent"
    );
    assert_eq!(
        query_text(
            &db,
            "SELECT uri_segment FROM jobs WHERE id = 'unsafe-parent'"
        )
        .await
        .unwrap(),
        "build-test"
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM jobs WHERE uri_segment GLOB '*[^a-z0-9-]*'"
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(DISTINCT uri_segment) FROM jobs WHERE parent_job_id = 'parent-1'"
        )
        .await
        .unwrap(),
        3
    );
    assert_eq!(
        query_text(&db, "SELECT uri_segment FROM jobs WHERE id = 'task-1'")
            .await
            .unwrap(),
        "explore"
    );
    assert_eq!(
        query_text(&db, "SELECT uri_segment FROM jobs WHERE id = 'task-2'")
            .await
            .unwrap(),
        "explore-task-2"
    );
    assert_eq!(
        query_text(&db, "SELECT uri_segment FROM jobs WHERE id = 'task-3'")
            .await
            .unwrap(),
        "explore-2"
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'parent-1' AND uri_segment IS NOT NULL"
        )
        .await
        .unwrap(),
        3
    );
    assert_eq!(
        query_text(&db, "SELECT uri_segment FROM chats WHERE id = 'chat-1'")
            .await
            .unwrap(),
        "chat"
    );
    assert_eq!(
        query_text(&db, "SELECT uri_segment FROM chats WHERE id = 'chat-2'")
            .await
            .unwrap(),
        "chat-chat-2"
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(DISTINCT uri_segment) FROM chats WHERE project_id = 'project-1'"
        )
        .await
        .unwrap(),
        2
    );
}

#[tokio::test]
async fn migration_0042_backfills_memory_spine_columns() {
    let temp = tempdir().unwrap();
    let path = temp.keep().join("cairn-memory-0042.db");
    let db = LocalDb::open_unsynced_for_test(path).await.unwrap();

    let pre = MigrationRunner::new(TURSO_MIGRATIONS[..41].to_vec())
        .run(&db)
        .await
        .unwrap();
    assert_eq!(pre.len(), 41);

    db.execute_script(
        "
            INSERT OR IGNORE INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
             VALUES ('workspace', 'default', 'Workspace', 'WKS', '/tmp/workspace', 1, 1, 1);
            INSERT OR IGNORE INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-1', 'default', 'Project', 'PRJ', '/tmp/project', 1, 1);
            INSERT INTO memories(id, project_id, content, confidence, status, provenance_uri, created_at, updated_at, surfaced_count, active)
             VALUES ('workspace-memory', NULL, 'workspace content', 'tentative', 'handled', NULL, 1, 1, 0, 1);
            INSERT INTO memories(id, project_id, content, confidence, status, provenance_uri, created_at, updated_at, surfaced_count, active)
             VALUES ('project-memory', 'project-1', 'project content', 'tentative', 'pending', NULL, 2, 2, 0, 1);
            INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
             VALUES ('issue-1', 'project-1', 1, 'Memory triage', 'active', 1, 1);
            INSERT INTO memory_triage_issue_memories(issue_id, memory_id)
             VALUES ('issue-1', 'project-memory');
            ",
    )
    .await
    .unwrap();

    let applied = MigrationRunner::new(vec![TURSO_MIGRATIONS[41]])
        .run(&db)
        .await
        .unwrap();
    assert_eq!(
        applied,
        vec!["0042_memory_scope_node_id_and_status_lattice".to_string()]
    );

    assert_eq!(
        query_text(
            &db,
            "SELECT status FROM memories WHERE id = 'workspace-memory'"
        )
        .await
        .unwrap(),
        "claimed"
    );
    assert_eq!(
        query_text(
            &db,
            "SELECT project_id || ':' || scope || ':' || scope_value FROM memories WHERE id = 'workspace-memory'"
        )
        .await
        .unwrap(),
        "workspace:workspace:workspace"
    );
    let applied_0043 = MigrationRunner::new(vec![TURSO_MIGRATIONS[42]])
        .run(&db)
        .await
        .unwrap();
    assert_eq!(
        applied_0043,
        vec!["0043_memory_triage_decision".to_string()]
    );

    assert_eq!(
        query_text(
            &db,
            "SELECT scope || ':' || scope_value FROM memories WHERE id = 'project-memory'"
        )
        .await
        .unwrap(),
        "project:project-1"
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM memories WHERE status = 'handled'"
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM memories WHERE job_id IS NULL AND node_seq IS NULL AND promoted_commit_sha IS NULL AND reason IS NULL"
        )
        .await
        .unwrap(),
        2
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM pragma_table_info('memories') WHERE name IN ('scope', 'scope_value', 'job_id', 'node_seq', 'promoted_commit_sha', 'reason')"
        )
        .await
        .unwrap(),
        6
    );
    assert_eq!(
        query_text(
            &db,
            "SELECT dflt_value FROM pragma_table_info('memories') WHERE name = 'status'"
        )
        .await
        .unwrap(),
        "'draft'"
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'idx_memories_job_node_seq'"
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM memory_triage_issue_memories WHERE issue_id = 'issue-1' AND memory_id = 'project-memory'"
        )
        .await
        .unwrap(),
        1
    );

    let applied_0044 = MigrationRunner::new(vec![TURSO_MIGRATIONS[43]])
        .run(&db)
        .await
        .unwrap();
    assert_eq!(
        applied_0044,
        vec!["0044_jobs_memory_review_state".to_string()]
    );
    let applied_0045 = MigrationRunner::new(vec![TURSO_MIGRATIONS[44]])
        .run(&db)
        .await
        .unwrap();
    assert_eq!(
        applied_0045,
        vec!["0045_memory_canon_v2_consolidation".to_string()]
    );
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM memories")
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM memory_triage_issue_memories")
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM pragma_table_info('memories') WHERE name IN ('confidence', 'active', 'surfaced_count', 'last_surfaced_at')"
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM pragma_table_info('memories') WHERE name = 'name'"
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM pragma_table_info('memories') WHERE name IN ('job_id', 'node_seq') AND \"notnull\" = 1"
        )
        .await
        .unwrap(),
        2
    );
}

#[tokio::test]
async fn migration_0025_removes_managers_with_referencing_data() {
    let temp = tempdir().unwrap();
    let path = temp.keep().join("cairn-remove-managers.db");
    let db = LocalDb::open_unsynced_for_test(path).await.unwrap();

    let pre = MigrationRunner::new(TURSO_MIGRATIONS[..24].to_vec())
        .run(&db)
        .await
        .unwrap();
    assert_eq!(pre.len(), 24);

    db.execute_script(
        "
            INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','P','/tmp',1,1);
            INSERT INTO managers(id,project_id,name,branch,created_at,updated_at) VALUES('m','p','M','b',1,1);
            INSERT INTO issues(id,project_id,number,title,description,manager_id,created_at,updated_at) VALUES('i','p',1,'Issue title','Index me','m',1,1);
            INSERT INTO jobs(id,project_id,node_name,status,manager_id,created_at,updated_at) VALUES('j','p','N','running','m',1,1);
            INSERT INTO turns(id,session_id,sequence,manager_id,created_at,updated_at) VALUES('t','sess',1,'m',1,1);
            INSERT INTO messages(id,channel_type,channel_id,sender_name,content,recipient_manager_id,created_at) VALUES('msg','direct','i','system','hello','m',1);
            INSERT INTO merge_requests(id,job_id,project_id,issue_id,manager_id,title,source_branch,target_branch,opened_at,updated_at) VALUES('mr','j','p','i','m','PR','src','dst',1,1);
            ",
    )
    .await
    .unwrap();

    let applied = MigrationRunner::new(vec![TURSO_MIGRATIONS[24]])
        .run(&db)
        .await
        .unwrap();
    assert_eq!(applied, vec!["0025_remove_managers".to_string()]);

    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name LIKE '%manager%'"
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM sqlite_master WHERE name LIKE '%_new' OR name LIKE '%_old'"
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM issues WHERE id = 'i'")
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM jobs WHERE id = 'j'")
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM turns WHERE id = 't'")
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM messages WHERE id = 'msg'")
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM merge_requests WHERE id = 'mr'")
            .await
            .unwrap(),
        1
    );

    let (manager_fks, jobs_to_projects) = db
        .read(|conn| {
            Box::pin(async move {
                let mut tables = Vec::new();
                let mut rows = conn
                    .query("SELECT name FROM sqlite_master WHERE type = 'table'", ())
                    .await?;
                while let Some(row) = rows.next().await? {
                    tables.push(row.text(0)?);
                }
                drop(rows);

                let mut manager_fks = 0i64;
                let mut jobs_to_projects = 0i64;
                for table in &tables {
                    let q = format!("PRAGMA foreign_key_list('{table}')");
                    let mut rows = conn.query(&q, ()).await?;
                    while let Some(row) = rows.next().await? {
                        let target = row.text(2)?;
                        if target.starts_with("manager") {
                            manager_fks += 1;
                        }
                        if table == "jobs" && target == "projects" {
                            jobs_to_projects += 1;
                        }
                    }
                }
                Ok((manager_fks, jobs_to_projects))
            })
        })
        .await
        .unwrap();
    assert_eq!(
        manager_fks, 0,
        "no FK should still point at a manager table"
    );
    assert!(
        jobs_to_projects >= 1,
        "jobs must retain its non-manager FK to projects"
    );

    let before = query_i64(&db, "SELECT COUNT(*) FROM search_outbox")
        .await
        .unwrap();
    db.execute(
        "INSERT INTO issues(id,project_id,number,title,description,created_at,updated_at) VALUES('i2','p',2,'Another','Index me too',2,2)",
        (),
    )
    .await
    .unwrap();
    let after = query_i64(&db, "SELECT COUNT(*) FROM search_outbox")
        .await
        .unwrap();
    assert_eq!(after, before + 1, "issues search trigger must still fire");
}
