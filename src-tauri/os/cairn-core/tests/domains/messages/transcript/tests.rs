use cairn_core::internal::orchestrator::attention_push::{Boundary, Push, Wake};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::messages::side_channel::{SideChannelNotice, SideChannelOrigin};
use cairn_core::messages::transcript::*;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::services::EventEmitter;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_db::turso::params;
use std::sync::{Arc, Mutex};
use tempfile::tempdir;

#[derive(Clone, Default)]
struct RecordingEmitter {
    events: Arc<Mutex<Vec<(String, serde_json::Value)>>>,
}

impl EventEmitter for RecordingEmitter {
    fn emit(&self, event: &str, payload: serde_json::Value) -> Result<(), String> {
        self.events
            .lock()
            .unwrap()
            .push((event.to_string(), payload));
        Ok(())
    }
    fn emit_empty(&self, event: &str) -> Result<(), String> {
        self.emit(event, serde_json::Value::Null)
    }
}

async fn orch_with_recorder() -> (Orchestrator, Arc<Mutex<Vec<(String, serde_json::Value)>>>) {
    let db = cairn_core_base::storage::migrated_test_db("transcript.db").await;
    let emitter = RecordingEmitter::default();
    let events = emitter.events.clone();
    let config_dir = tempdir().unwrap().keep();
    let index_path = config_dir.join("search-index.db");
    let db_state = Arc::new(DbState::new(
        Arc::new(db),
        Arc::new(SearchIndex::open_or_create(index_path).unwrap()),
    ));
    let services = Arc::new(TestServicesBuilder::new().with_emitter(emitter).build());
    let orch = Orchestrator::builder(
        db_state,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    (orch, events)
}

async fn seed_run(db: &LocalDb, run_id: &str) {
    let run_id = run_id.to_string();
    db.write(|conn| {
            let run_id = run_id.clone();
            Box::pin(async move {
                conn.execute("INSERT OR IGNORE INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('proj-1', 'default', 'Project', 'proj', '/tmp/repo', 1, 1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('issue-1', 'proj-1', 42, 'Issue', 'active', 1, 1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('exec-1', 'recipe-default', 'issue-1', 'proj-1', 'running', 1, 1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at) VALUES ('job-1', 'exec-1', 'builder', 'issue-1', 'proj-1', 'builder', 'builder', 'running', 1, 1)", ()).await?;
                conn.execute("INSERT INTO runs (id, project_id, issue_id, job_id, status, created_at, updated_at) VALUES (?1, 'proj-1', 'issue-1', 'job-1', 'live', 1, 1)", params![run_id.as_str()]).await?;
                Ok(())
            })
        }).await.unwrap();
}

fn events_changes(events: &Arc<Mutex<Vec<(String, serde_json::Value)>>>) -> Vec<serde_json::Value> {
    events
        .lock()
        .unwrap()
        .iter()
        .filter(|(name, payload)| {
            name == "db-change" && payload.get("table").and_then(|t| t.as_str()) == Some("events")
        })
        .map(|(_, payload)| payload.clone())
        .collect()
}

fn assert_scoped_events_insert(change: &serde_json::Value) {
    assert_eq!(change["table"], "events");
    assert_eq!(change["action"], "insert");
    assert_eq!(change["runId"], "run-1");
    assert_eq!(change["sessionId"], "session-1");
    assert_eq!(change["issueId"], "issue-1");
}

#[tokio::test]
async fn insert_side_channel_events_emits_scoped_events_change() {
    let (orch, events) = orch_with_recorder().await;
    seed_run(&orch.db.local, "run-1").await;

    let notice = SideChannelNotice {
        id: "notice-1".to_string(),
        parent_job_id: "job-1".to_string(),
        child_uri: "cairn://p/proj/42/1/child".to_string(),
        content: "child says hi".to_string(),
        origin: SideChannelOrigin::UserChild,
        late_tool_result: None,
        created_at: 1,
        delivered_at: None,
        replay_pending: false,
    };
    insert_side_channel_event(&orch, "run-1", Some("session-1"), &notice, false).await;

    let marker = orch.db.local.query_opt_text(
            "SELECT json_extract(data,'$.raw.late_tool_result') FROM events WHERE event_type='system:message'",
            (),
        ).await.unwrap();
    assert!(marker.is_none());

    let changes = events_changes(&events);
    assert_eq!(changes.len(), 1);
    assert_scoped_events_insert(&changes[0]);
}

#[tokio::test]
async fn insert_attention_push_events_emits_scoped_events_change() {
    let (orch, events) = orch_with_recorder().await;
    seed_run(&orch.db.local, "run-1").await;

    let push = Push {
        id: "push-1".to_string(),
        recipient: "job-1".to_string(),
        content_ref: "cairn://p/proj/42".to_string(),
        wake: Wake::Passive,
        boundary: Boundary::Event,
        key: "k".to_string(),
        created_at: 1,
        delivered_event_id: None,
        generation: 1,
    };
    insert_attention_push_events(
        &orch,
        "run-1",
        Some("session-1"),
        &[push],
        &["resolved body".to_string().into()],
        &[],
    )
    .await;

    let changes = events_changes(&events);
    assert_eq!(changes.len(), 1);
    assert_scoped_events_insert(&changes[0]);
}

async fn push_rows(db: &LocalDb, key: &str) -> Vec<(String, String, i64, Option<String>)> {
    let key = key.to_string();
    db.read(|conn| {
        let key = key.clone();
        Box::pin(async move {
            use cairn_core_base::storage::RowExt;
            let mut rows = conn
                .query(
                    "SELECT id, content_ref, generation, delivered_event_id
                           FROM attention_pushes WHERE key = ?1 ORDER BY rowid DESC",
                    params![key.as_str()],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push((row.text(0)?, row.text(1)?, row.i64(2)?, row.opt_text(3)?));
            }
            Ok(out)
        })
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn a_push_superseded_while_rendering_is_not_stamped_and_rides_the_next_drain() {
    use cairn_core::internal::orchestrator::attention_push::{list_pending, push};
    let (orch, _) = orch_with_recorder().await;
    let db = orch.db.local.clone();
    seed_run(&db, "run-1").await;
    let key = "resolved:cairn://p/proj/42";
    let (id, _) = push(
        &db,
        "job-1",
        "cairn://p/proj/42?first",
        Wake::Wake,
        Boundary::Event,
        key,
    )
    .await
    .unwrap();

    let rendered = list_pending(&db, "job-1").await.unwrap();
    assert_eq!(rendered.len(), 1);
    assert_eq!(rendered[0].generation, 1);

    let (superseding_id, _) = push(
        &db,
        "job-1",
        "cairn://p/proj/42?second",
        Wake::Wake,
        Boundary::Event,
        key,
    )
    .await
    .unwrap();
    assert_eq!(superseding_id, id, "supersession keeps the coalescing row");

    let carry = insert_attention_push_events(
        &orch,
        "run-1",
        Some("session-1"),
        &rendered,
        &["the first text".to_string().into()],
        &[],
    )
    .await;
    assert_eq!(carry, PushCarry::Superseded);
    assert_eq!(
        push_rows(&db, key).await,
        vec![(id.clone(), "cairn://p/proj/42?second".into(), 2, None)],
        "generation 2 is still pending, not spent by the stale render"
    );

    let next = list_pending(&db, "job-1").await.unwrap();
    assert_eq!(next[0].content_ref, "cairn://p/proj/42?second");
    let PushCarry::Carried(event) = insert_attention_push_events(
        &orch,
        "run-1",
        Some("session-1"),
        &next,
        &["the second text".to_string().into()],
        &[],
    )
    .await
    else {
        panic!("the current generation carries");
    };
    assert_eq!(
        push_rows(&db, key).await,
        vec![(id, "cairn://p/proj/42?second".into(), 2, Some(event.id))]
    );
    assert!(list_pending(&db, "job-1").await.unwrap().is_empty());
}

#[tokio::test]
async fn a_supersession_after_the_stamp_starts_a_fresh_pending_row() {
    use cairn_core::internal::orchestrator::attention_push::{list_pending, push};
    let (orch, _) = orch_with_recorder().await;
    let db = orch.db.local.clone();
    seed_run(&db, "run-1").await;
    let key = "resolved:cairn://p/proj/42";
    let (id, _) = push(
        &db,
        "job-1",
        "cairn://p/proj/42?first",
        Wake::Wake,
        Boundary::Event,
        key,
    )
    .await
    .unwrap();

    let rendered = list_pending(&db, "job-1").await.unwrap();
    let PushCarry::Carried(event) = insert_attention_push_events(
        &orch,
        "run-1",
        Some("session-1"),
        &rendered,
        &["the first text".to_string().into()],
        &[],
    )
    .await
    else {
        panic!("an unsuperseded render carries");
    };

    let (fresh, _) = push(
        &db,
        "job-1",
        "cairn://p/proj/42?second",
        Wake::Wake,
        Boundary::Event,
        key,
    )
    .await
    .unwrap();
    assert_ne!(fresh, id);
    assert_eq!(
        push_rows(&db, key).await,
        vec![
            (fresh, "cairn://p/proj/42?second".into(), 1, None),
            (id, "cairn://p/proj/42?first".into(), 1, Some(event.id)),
        ]
    );
}

#[tokio::test]
async fn insert_side_channel_events_sync_emits_scoped_events_change() {
    let (orch, events) = orch_with_recorder().await;
    seed_run(&orch.db.local, "run-1").await;

    let notice = SideChannelNotice {
        id: "notice-sync-1".to_string(),
        parent_job_id: "job-1".to_string(),
        child_uri: "cairn://p/proj/42/1/child".to_string(),
        content: "resume-time notice".to_string(),
        origin: SideChannelOrigin::UserChild,
        late_tool_result: None,
        created_at: 1,
        delivered_at: None,
        replay_pending: false,
    };
    insert_side_channel_events_sync(&orch, "run-1", Some("session-1"), None, &[notice]).unwrap();

    let changes = events_changes(&events);
    assert_eq!(changes.len(), 1);
    assert_scoped_events_insert(&changes[0]);
}
