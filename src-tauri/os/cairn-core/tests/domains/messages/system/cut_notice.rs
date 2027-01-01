use cairn_core::messages::system::testing::notify_parent_of_cut_conn;
use cairn_core::messages::system::{
    read_cut_ending_conn, task_cut_key, told_of_cut_conn, CutEnding,
};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_workflow::effects::types::JobEvent;

async fn migrated_db() -> LocalDb {
    cairn_core_base::storage::migrated_test_db("system-test.db").await
}

async fn seed_node_and_subtask(db: &LocalDb) -> (String, String) {
    db.execute_script(
        "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj-1', 'default', 'Test Project', 'proj', '/tmp/test-repo', 1, 1);
            INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
             VALUES ('issue-1', 'proj-1', 42, 'test issue', 1, 1);
            INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-1', 'recipe-default', 'issue-1', 'proj-1', 'running', 1, 1);
            INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at)
             VALUES ('job-builder', 'exec-1', 'builder', 'issue-1', 'proj-1', 'builder', 'builder', 'complete', 1, 1);
            INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at)
             VALUES ('job-review', 'exec-1', 'job-builder', 'issue-1', 'proj-1', 'review', 'review', 'complete', 1, 1);
            ",
    )
    .await
    .unwrap();
    ("job-builder".to_string(), "job-review".to_string())
}

async fn seed_cut_review(db: &LocalDb) {
    seed_node_and_subtask(db).await;
    db.execute_script(
        "INSERT INTO sessions(id, job_id, status, created_at, updated_at)
               VALUES ('sess-review', 'job-review', 'open', 1, 1);
             INSERT INTO runs(id, job_id, status, session_id, created_at, updated_at)
               VALUES ('run-review', 'job-review', 'exited', 'sess-review', 1, 1),
                      ('run-builder', 'job-builder', 'live', NULL, 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                               end_reason, started_at, ended_at, created_at, updated_at)
               VALUES ('t-cut', 'sess-review', 'run-review', 'job-review', 1, 'interrupted',
                       'initial', 'watchdog_recovery', 10, 200, 10, 200);
             INSERT INTO codex_watchdog_leases(run_id, session_id, provider_turn_id, generation,
                               runner_boot_id, phase, phase_deadline_at,
                               last_provider_progress_at, last_worker_heartbeat_at, armed_at,
                               updated_at, state)
               VALUES ('run-review', 'sess-review', 't-cut', 'g1', 'boot', 'provider_progress',
                       190, 149, 190, 10, 200, 'terminalized');
             UPDATE jobs SET current_turn_id = 't-cut' WHERE id = 'job-review';",
    )
    .await
    .unwrap();
}

async fn cut_ending(db: &LocalDb) -> Option<CutEnding> {
    db.read(|conn| Box::pin(async move { read_cut_ending_conn(conn, "job-review").await }))
        .await
        .unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn a_cut_recipe_child_stopped_without_finishing_and_its_parent_is_told_once() {
    let db = migrated_db().await;
    seed_cut_review(&db).await;
    let ending = cut_ending(&db).await.expect("the review rests on its cut");
    let label = "review (cairn://p/proj/42/1/builder/task/review)";
    let line = ending.sentence(&JobEvent::Completed, label).unwrap();
    assert!(!line.contains("finished successfully"), "{line}");
    assert!(!line.contains("ended without"), "{line}");
    assert!(line.contains("stopped without finishing"), "{line}");
    assert!(
        line.contains("cut its last turn after 51 seconds"),
        "{line}"
    );
    assert!(line.contains("run it again"), "{line}");
    assert_eq!(ending.owes_parent(), Some("job-builder"));

    let key = task_cut_key("job-review", &ending.cuts.head().turn_id);
    for expected in [true, false] {
        let key = key.clone();
        let written = db
            .write(|conn| {
                let key = key.clone();
                Box::pin(async move {
                    notify_parent_of_cut_conn(conn, "job-builder", "notice", &key).await
                })
            })
            .await
            .unwrap();
        assert_eq!(written, expected);
    }
    let ids: Vec<String> = db
        .query_all(
            "SELECT m.id FROM messages m JOIN message_recipients r ON r.message_id = m.id
                  WHERE r.recipient_job_id = 'job-builder'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(ids, vec!["reconcile:task-cut:job-review:t-cut".to_string()]);

    let told = |turn: &'static str| {
        db.read(move |conn| {
            Box::pin(async move { told_of_cut_conn(conn, "job-review", turn, "job-builder").await })
        })
    };
    assert!(told("t-cut").await.unwrap());
    assert!(!told("t-later-cut").await.unwrap());
}
