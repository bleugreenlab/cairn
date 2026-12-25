use cairn_core::internal::orchestrator::parent_wake::*;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

async fn migrated_db() -> LocalDb {
    cairn_core_base::storage::migrated_test_db("parent-wake.db").await
}

async fn seed_parent_child(db: &LocalDb, parent_status: &str) {
    let parent_status = parent_status.to_string();
    db.write(|conn| {
            let parent_status = parent_status.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                     VALUES('p', 'w', 'Project', 'proj', '/tmp/repo', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
                     VALUES('parent', 'p', 1, 'Parent', 'backlog', 'backlog', 'none', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at, parent_issue_id)
                     VALUES('child', 'p', 2, 'Child', 'backlog', 'backlog', 'none', 2, 2, 'parent')",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at)
                     VALUES('parent-job', 'p', 'parent', ?1, 'session-parent', 3, 3)",
                    params![parent_status.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn passive_parent_push_is_fingerprinted_and_never_rousing() {
    let db = migrated_db().await;
    seed_parent_child(&db, "complete").await;

    assert!(queue_passive_parent_push(
        &db,
        "child",
        "cairn://p/proj/2/1/builder/checks",
        "turn-checks-infrastructure:child",
        "state-a",
    )
    .await
    .unwrap());
    assert!(!queue_passive_parent_push(
        &db,
        "child",
        "cairn://p/proj/2/1/builder/checks",
        "turn-checks-infrastructure:child",
        "state-a",
    )
    .await
    .unwrap());
    assert!(queue_passive_parent_push(
        &db,
        "child",
        "cairn://p/proj/2/1/builder/checks",
        "turn-checks-infrastructure:child",
        "state-b",
    )
    .await
    .unwrap());

    let row = db
        .query_one(
            "SELECT wake, fingerprint, COUNT(*) OVER () FROM attention_pushes
                 WHERE recipient = 'parent-job' AND key = 'turn-checks-infrastructure:child'
                 ORDER BY created_at DESC LIMIT 1",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(row, ("passive".to_string(), "state-b".to_string(), 1));
}

#[tokio::test]
async fn a_closed_parent_thread_takes_no_passive_push_and_reopening_restores_it() {
    let db = migrated_db().await;
    seed_parent_child(&db, "complete").await;
    db.execute_script(
        "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('t','p','general','closed','none',1,1);
             INSERT INTO jobs(id, thread_id, project_id, status, node_name, uri_segment,
                              current_session_id, created_at, updated_at)
               VALUES('thread-job','t','p','idle','thread','thread','session-thread',3,3);
             UPDATE issues SET parent_issue_id = NULL, parent_thread_id = 't' WHERE id = 'child';",
    )
    .await
    .unwrap();

    let push = || {
        queue_passive_parent_push(
            &db,
            "child",
            "cairn://p/proj/2/1/builder/checks",
            "turn-checks-infrastructure:child",
            "state-a",
        )
    };
    assert!(!push().await.unwrap(), "a closed thread takes no push");
    assert_eq!(
        db.query_one("SELECT COUNT(*) FROM attention_pushes", (), |row| row
            .i64(0))
            .await
            .unwrap(),
        0,
        "and nothing is persisted for it to find on reopen"
    );

    db.execute("UPDATE threads SET status='active' WHERE id='t'", ())
        .await
        .unwrap();
    assert!(push().await.unwrap(), "reopening restores the push path");
    assert_eq!(
        db.query_one(
            "SELECT recipient FROM attention_pushes LIMIT 1",
            (),
            |row| row.text(0)
        )
        .await
        .unwrap(),
        "thread-job"
    );
}

#[tokio::test]
async fn load_parent_job_ignores_failed_parent_jobs() {
    let db = migrated_db().await;
    seed_parent_child(&db, "failed").await;

    assert!(load_parent_job(&db, "child").unwrap().is_none());
}

#[tokio::test]
async fn load_parent_job_ignores_delegated_sub_task_jobs() {
    let db = migrated_db().await;
    seed_parent_child(&db, "complete").await;

    db.execute(
            "INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, parent_job_id, created_at, updated_at)
             VALUES('subtask-job', 'p', 'parent', 'complete', 'session-subtask', 'parent-job', 9, 9)",
            (),
        )
        .await
        .unwrap();

    assert_eq!(
        load_parent_job(&db, "child").unwrap().as_deref(),
        Some("parent-job"),
    );
}

#[tokio::test]
async fn load_parent_job_prefers_recorded_spawning_job() {
    let db = migrated_db().await;
    seed_parent_child(&db, "complete").await;
    db.execute_script(
            "
            INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at)
            VALUES('other-root', 'p', 'parent', 'running', 'session-other', 50, 50);
            UPDATE issues SET parent_job_id = 'parent-job' WHERE id = 'child';
            ",
        )
        .await
        .unwrap();

    assert_eq!(
        load_parent_job(&db, "child").unwrap().as_deref(),
        Some("parent-job"),
    );
}

#[tokio::test]
async fn load_parent_job_drops_a_spawner_whose_execution_was_superseded() {
    let db = migrated_db().await;
    seed_parent_child(&db, "idle").await;
    db.execute_script(
            "
            -- CAIRN-4665: an issue has at most ONE canonical execution, enforced
            -- by a partial unique index. The retired attempt says so explicitly
            -- rather than being inferred from its lower `seq`, which is exactly
            -- the generalization this fixture's contract now rests on.
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
              VALUES('e1', 'r', 'parent', 'p', 'complete', 1, 1, 'superseded');
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
              VALUES('e2', 'r', 'parent', 'p', 'running', 10, 2, 'canonical');
            UPDATE jobs SET execution_id = 'e1' WHERE id = 'parent-job';
            INSERT INTO jobs(id, project_id, issue_id, execution_id, status, current_session_id, started_at, created_at, updated_at)
              VALUES('parent-job-2', 'p', 'parent', 'e2', 'running', 'session-2', 11, 10, 10);
            UPDATE issues SET parent_job_id = 'parent-job' WHERE id = 'child';
            ",
        )
        .await
        .unwrap();

    assert_eq!(
        load_parent_job(&db, "child").unwrap().as_deref(),
        Some("parent-job-2"),
    );
}

#[tokio::test]
async fn load_parent_job_edge_falls_back_when_spawner_unresumable() {
    let db = migrated_db().await;
    seed_parent_child(&db, "complete").await;
    db.execute_script(
            "
            INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at)
            VALUES('dead-job', 'p', 'parent', 'failed', 'session-dead', 40, 40);
            UPDATE issues SET parent_job_id = 'dead-job' WHERE id = 'child';
            ",
        )
        .await
        .unwrap();

    assert_eq!(
        load_parent_job(&db, "child").unwrap().as_deref(),
        Some("parent-job"),
    );
}
