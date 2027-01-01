use cairn_core::messages::system::*;
use cairn_core::models::ChannelType;
use cairn_core_base::storage::LocalDb;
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
async fn a_result_written_before_the_cut_stands() {
    let db = migrated_db().await;
    seed_cut_review(&db).await;
    db.execute(
            "INSERT INTO artifacts (id, job_id, artifact_type, output_name, data, created_at, updated_at)
             VALUES ('a', 'job-review', 'review', 'review', '{\"approval\":\"approved\"}', 5, 5)",
            (),
        )
        .await
        .unwrap();
    let ending = cut_ending(&db).await.unwrap();
    assert_eq!(
        ending.sentence(&JobEvent::Completed, "review").as_deref(),
        Some(
            "review finished successfully; its last turn after that was cut by the watchdog \
                 and not continued"
        )
    );
    assert_eq!(ending.owes_parent(), None);

    db.execute_script(
        "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                               started_at, ended_at, created_at, updated_at)
               VALUES ('t-next', 'sess-review', 'run-review', 'job-review', 2, 'complete',
                       'follow_up', 201, 210, 201, 210);
             UPDATE jobs SET current_turn_id = 't-next' WHERE id = 'job-review';",
    )
    .await
    .unwrap();
    assert!(cut_ending(&db).await.is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn job_context_uri_for_subtask_uses_task_form() {
    let db = migrated_db().await;
    let (_top, sub) = seed_node_and_subtask(&db).await;

    let ctx = lookup_job_context_async(&db, &sub)
        .await
        .unwrap()
        .expect("sub-task job context");

    assert_eq!(ctx.node_name, "review");
    assert_eq!(ctx.channel_id, "proj/42");
    assert_eq!(
            ctx.uri.as_deref(),
            Some("cairn://p/proj/42/1/builder/task/review"),
            "sub-task URI must nest under its parent (was the bug — it used to be cairn://p/proj/42/1/review)"
        );
}

#[tokio::test(flavor = "current_thread")]
async fn job_context_uri_for_top_level_node_unchanged() {
    let db = migrated_db().await;
    let (top, _sub) = seed_node_and_subtask(&db).await;

    let ctx = lookup_job_context_async(&db, &top)
        .await
        .unwrap()
        .expect("top-level job context");

    assert_eq!(ctx.node_name, "builder");
    assert_eq!(
        ctx.uri.as_deref(),
        Some("cairn://p/proj/42/1/builder"),
        "top-level job URI shape must not regress from the parent-join change"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn job_context_uri_round_trips_through_parse_uri() {
    let db = migrated_db().await;
    let (top, sub) = seed_node_and_subtask(&db).await;

    let top_uri = lookup_job_context_async(&db, &top)
        .await
        .unwrap()
        .and_then(|c| c.uri)
        .expect("top-level URI");
    assert!(
        matches!(
            cairn_uri::parse_uri(&top_uri),
            Some(cairn_uri::CairnResource::Node { .. })
        ),
        "top-level URI should parse as Node: {top_uri}"
    );

    let sub_uri = lookup_job_context_async(&db, &sub)
        .await
        .unwrap()
        .and_then(|c| c.uri)
        .expect("sub-task URI");
    assert!(
        matches!(
            cairn_uri::parse_uri(&sub_uri),
            Some(cairn_uri::CairnResource::Task { .. })
        ),
        "sub-task URI should parse as Task: {sub_uri}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn thread_jobs_resolve_thread_channel_and_canonical_uris() {
    let db = migrated_db().await;
    let fixture = cairn_core_base::threads::testing::seed_thread_session(&db).await;

    let session = lookup_job_context_async(&db, fixture.session_job_id)
        .await
        .unwrap()
        .expect("thread session context");
    assert_eq!(session.channel_type, ChannelType::Thread);
    assert_eq!(session.channel_id, fixture.thread_id);
    assert_eq!(
        session.uri.as_deref(),
        Some("cairn://p/thread-project/t/design")
    );

    let task = lookup_job_context_async(&db, fixture.task_job_id)
        .await
        .unwrap()
        .expect("thread task context");
    assert_eq!(task.channel_type, ChannelType::Thread);
    assert_eq!(task.channel_id, fixture.thread_id);
    assert_eq!(
        task.uri.as_deref(),
        Some("cairn://p/thread-project/t/design/task/task")
    );
}

#[tokio::test(flavor = "current_thread")]
async fn job_context_uri_is_none_for_job_without_uri_segment() {
    let db = migrated_db().await;
    db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj-x', 'default', 'X', 'X', '/tmp/x', 1, 1);
            INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
             VALUES ('issue-x', 'proj-x', 1, 't', 1, 1);
            INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-x', 'recipe-default', 'issue-x', 'proj-x', 'running', 1, 1);
            INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at)
             VALUES ('job-x', 'exec-x', 'legacy', 'issue-x', 'proj-x', 'legacy', 'complete', 1, 1);
            ",
        )
        .await
        .unwrap();

    let ctx = lookup_job_context_async(&db, "job-x")
        .await
        .unwrap()
        .expect("legacy job context");
    assert_eq!(ctx.uri, None);
}
