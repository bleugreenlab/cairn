use super::standing::{load_node_activity, render_node_activity, NodeActivity};
use super::*;
use cairn_common::query::QueryParam;
use cairn_core_base::storage::history_pack::testing::{
    evict_all, publish_for_test, read_both, seed_fixture_execution,
};

async fn seed_node_and_task(db: &LocalDb) {
    db.execute_script(
        "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
               VALUES ('issue-1', 'p', 7, 'An issue', 1, 1);
             UPDATE executions SET issue_id = 'issue-1', seq = 1 WHERE id = 'exec-1';
             UPDATE jobs SET issue_id = 'issue-1', node_name = 'builder', uri_segment = 'builder'
               WHERE id = 'job-1';
             INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, node_name,
                               uri_segment, status, created_at, updated_at)
               VALUES ('job-task', 'exec-1', 'job-1', 'issue-1', 'p', 'review', 'review',
                       'complete', 30, 30);
             INSERT INTO sessions (id, job_id, status, created_at, updated_at)
               VALUES ('sess-task', 'job-task', 'active', 30, 30);
             INSERT INTO runs (id, project_id, job_id, session_id, status, created_at, updated_at)
               VALUES ('run-task', 'p', 'job-task', 'sess-task', 'exited', 30, 30);
             INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
               VALUES ('turn-task', 'sess-task', 'run-task', 'job-task', 1, 'complete', 30, 30);
             INSERT INTO events (id, run_id, session_id, turn_id, sequence, timestamp, event_type,
                                 data, created_at)
               VALUES ('task-1', 'run-task', 'sess-task', 'turn-task', 1, 30, 'user',
                       '{\"eventType\":\"user\",\"content\":\"the delegated task\"}', 30),
                      ('task-2', 'run-task', 'sess-task', 'turn-task', 2, 31, 'assistant',
                       '{\"eventType\":\"assistant\",\"content\":\"task done\"}', 31);",
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn an_archived_node_keeps_its_activity_section() {
    use cairn_core_base::storage::history_pack::testing::{
        archive_for_test, resolve_fixture_issue,
    };

    let db = cairn_core_base::storage::migrated_test_db("node-activity-archived").await;
    seed_fixture_execution(&db, "node-activity-archived").await;
    resolve_fixture_issue(&db, 1).await;
    publish_for_test(&db, "exec-1").await;
    let activity = || async {
        let archived = cairn_core_base::storage::events::history::archived_run_sql(&db, "r.id");
        db.read(move |conn| {
            let archived = archived.clone();
            Box::pin(async move { Ok(load_node_activity(conn, "job-1", &archived).await) })
        })
        .await
        .unwrap()
    };
    let counts = |activity: &NodeActivity| {
        render_node_activity(&NodeActivity {
            runs: activity.runs,
            turns: activity.turns,
            events: activity.events,
            last_activity: activity.last_activity,
            latest: None,
        })
    };

    let before = activity().await.expect("a node with events has activity");
    assert_eq!(
        (before.runs, before.turns, before.events),
        (2, 2, 8),
        "the fixture's shape"
    );
    assert_eq!(before.latest.as_deref(), Some("second run"));

    archive_for_test(&db).await;
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM events", ())
            .await
            .unwrap(),
        Some(0),
        "the real evictor drained the node's events"
    );
    let after = activity()
        .await
        .expect("an archived node keeps its Activity section");
    assert_eq!(counts(&after), counts(&before));
    assert_eq!(after.latest, None, "the preview reads hot rows only");
}

#[tokio::test]
async fn node_and_task_turn_detail_keep_the_resolving_checkout() {
    let db = cairn_core_base::storage::migrated_test_db("node-hot-checkouts").await;
    seed_fixture_execution(&db, "node-hot-checkouts").await;
    seed_node_and_task(&db).await;
    for cataloged in [false, true] {
        if cataloged {
            publish_for_test(&db, "exec-1").await;
        }
        for task in [false, true] {
            let statements = db.read_statement_count();
            let before = db.read_checkout_count();
            let turn = if task {
                read_task_chat_turn(&db, "proj", 7, 1, "builder", "review", 1)
                    .await
                    .unwrap()
            } else {
                read_node_chat_turn(&db, "proj", 7, 1, "builder", 1)
                    .await
                    .unwrap()
            };
            assert!(
                turn.contains(if task {
                    "task done"
                } else {
                    "the restored body"
                }),
                "{turn}"
            );
            assert_eq!(
                db.read_checkout_count() - before,
                1,
                "turn task={task}, catalog={cataloged}"
            );
            assert_eq!(
                db.read_statement_count() - statements,
                if task { 11 } else { 9 },
                "metadata (the node's four key steps, a task's key and row) + session + turn + edit journal + events"
            );
            let statements = db.read_statement_count();
            let before = db.read_checkout_count();
            let detail = if task {
                read_task_chat_event(&db, "proj", 7, 1, "builder", "review", 1, 2)
                    .await
                    .unwrap()
            } else {
                read_node_chat_event(&db, "proj", 7, 1, "builder", 1, 2)
                    .await
                    .unwrap()
            };
            assert!(
                detail.contains(if task {
                    "task done"
                } else {
                    "the restored body"
                }),
                "{detail}"
            );
            assert_eq!(
                db.read_checkout_count() - before,
                1,
                "detail task={task}, catalog={cataloged}"
            );
            assert_eq!(
                db.read_statement_count() - statements,
                if task { 9 } else { 7 },
                "metadata (the node's four key steps) + run ordinal + event"
            );
        }
    }
}

#[tokio::test]
async fn every_transcript_resource_reads_the_same_through_a_pack() {
    let db = cairn_core_base::storage::migrated_test_db("resource-parity.db").await;
    let events = seed_fixture_execution(&db, "resource-parity").await;
    seed_node_and_task(&db).await;
    db.execute(
        "UPDATE events SET change_applied_at = NULL WHERE id = ?1",
        (events.restored.as_str(),),
    )
    .await
    .unwrap();
    publish_for_test(&db, "exec-1").await;

    let (hot, forced) = read_both(&db, || every_resource(&db)).await;
    assert_eq!(hot, forced);

    let body = |name: &str| {
        hot.iter()
            .find(|(label, _)| *label == name)
            .unwrap()
            .1
            .as_ref()
            .unwrap()
    };
    assert!(
        body("chat/raw").contains("the restored body"),
        "{}",
        body("chat/raw")
    );
    assert!(body("chat/1/2 assistant").contains("the restored body"));
    assert!(body("chat/1/2 assistant").contains("- Status: `applied`"));
    assert!(hot
        .iter()
        .find(|(label, _)| *label == "chat/1/99 missing")
        .unwrap()
        .1
        .as_ref()
        .unwrap_err()
        .contains("not found"));
    for (name, rendered) in &hot {
        if *name == "chat/1/99 missing" {
            continue;
        }
        let rendered = rendered.as_ref().unwrap();
        assert!(
            !rendered.contains("- Applied:") && !rendered.contains(" ago"),
            "{name} must not compare a wall-clock age: {rendered}"
        );
    }
    assert!(
        body("chat/1/4 tool result").contains("**Tool Result (mcp__cairn__read):**"),
        "{}",
        body("chat/1/4 tool result")
    );
    assert!(body("task chat/raw").contains("the delegated task"));
    assert!(body("task chat/1/2").contains("task done"));

    evict_all(&db).await;
    let evicted = every_resource(&db).await;
    assert_eq!(hot, evicted);
}

async fn every_resource(db: &LocalDb) -> Vec<(&'static str, Result<String, String>)> {
    let (key, number, exec) = ("proj", 7, 1);
    let json = json_format();
    vec![
        (
            "chat",
            read_node_chat(db, key, number, exec, "builder", &[]).await,
        ),
        (
            "chat/raw",
            read_node_chat_raw(db, key, number, exec, "builder", &[]).await,
        ),
        (
            "chat/raw json",
            read_node_chat_raw(db, key, number, exec, "builder", &json).await,
        ),
        (
            "chat/turn/1",
            read_node_chat_turn(db, key, number, exec, "builder", 1).await,
        ),
        (
            "chat/1/2 assistant",
            read_node_chat_event(db, key, number, exec, "builder", 1, 2).await,
        ),
        (
            "chat/1/4 tool result",
            read_node_chat_event(db, key, number, exec, "builder", 1, 4).await,
        ),
        (
            "chat/1/99 missing",
            read_node_chat_event(db, key, number, exec, "builder", 1, 99).await,
        ),
        (
            "task chat",
            read_task_chat(db, key, number, exec, "builder", "review", &[]).await,
        ),
        (
            "task chat/raw",
            read_task_chat_raw(db, key, number, exec, "builder", "review", &[]).await,
        ),
        (
            "task chat/raw json",
            read_task_chat_raw(db, key, number, exec, "builder", "review", &json).await,
        ),
        (
            "task chat/turn/1",
            read_task_chat_turn(db, key, number, exec, "builder", "review", 1).await,
        ),
        (
            "task chat/1/2",
            read_task_chat_event(db, key, number, exec, "builder", "review", 1, 2).await,
        ),
    ]
}

fn json_format() -> Vec<QueryParam> {
    vec![QueryParam {
        key: "format".to_string(),
        value: "json".to_string(),
    }]
}
