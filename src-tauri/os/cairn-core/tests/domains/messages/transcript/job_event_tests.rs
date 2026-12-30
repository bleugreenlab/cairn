use cairn_core::internal::orchestrator::attention_push::{Boundary, Wake};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::messages::queued::Delivery;
use cairn_core::messages::side_channel::SideChannelNotice;
use cairn_core::messages::side_channel::SideChannelOrigin;
use cairn_core::messages::transcript::testing::*;
use cairn_core::messages::transcript::*;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::services::EventEmitter;
use cairn_core_base::storage::LocalDb;
use cairn_core_base::storage::{RowExt, SearchIndex};
use cairn_db::turso::params;
use std::sync::Arc;
use std::sync::Mutex;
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
async fn insert_queued_user_events_emits_scoped_events_change() {
    let (orch, events) = orch_with_recorder().await;
    seed_run(&orch.db.local, "run-1").await;

    let actor = cairn_common::identity::PrincipalRef::Machine {
        device_id: "fixture".into(),
    };
    let source = cairn_db::operator_deliveries::OperatorSource {
        text: "follow up".into(),
        generated: String::new(),
        attachment_uris: vec![],
        comment_ranges: None,
    };
    let msg = cairn_core::messages::queued::enqueue_idempotent_attributed(
        &orch.db.local,
        "job-1",
        "follow up",
        Delivery::Steer,
        "queue-fixture",
        &actor,
        Some(&source),
    )
    .unwrap();
    cairn_core::messages::queued::claim_all_for_job_async(&orch.db.local, "job-1")
        .await
        .unwrap();
    insert_queued_user_event(&orch, "run-1", Some("session-1"), &msg, false).await;

    let changes = events_changes(&events);
    assert_eq!(changes.len(), 1);
    assert_scoped_events_insert(&changes[0]);

    let data = orch
        .db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT data FROM events WHERE run_id = 'run-1' AND event_type = 'user'",
                        (),
                    )
                    .await?;
                cairn_core_base::storage::next_text(&mut rows, 0).await
            })
        })
        .await
        .unwrap();
    let stored: serde_json::Value =
        serde_json::from_str(data.as_deref().expect("queued event data")).unwrap();
    assert_eq!(stored["queuedMessageId"], msg.id);
    assert_eq!(stored["raw"]["queued_message_id"], msg.id);
    let delivery = cairn_db::operator_deliveries::latest(&orch.db.local, "job-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(delivery.id, msg.id);
    assert_eq!(delivery.run_id, "run-1");
    assert_eq!(delivery.session_id.as_deref(), Some("session-1"));
    let source: serde_json::Value = serde_json::from_str(&delivery.source_payload).unwrap();
    assert_eq!(source["text"], "follow up");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn briefing_agent_only_placements_keep_durable_receipts_in_both_sinks() {
    use cairn_core::internal::orchestrator::attention_push as attention;

    let (orch, _) = orch_with_recorder().await;
    seed_run(&orch.db.local, "run-1").await;
    const WORDS: &str = "écho\n(Cite as literal.)";
    orch.db
        .local
        .execute(
            r#"INSERT INTO messages (id, channel_type, sender_name, content, created_at,
                                         operator_author_provenance)
             VALUES ('thread-input', 'thread', 'écho', ?1, 1,
                     '{"kind":"operator","principal":{"kind":"machine","device_id":"fixture"}}')"#,
            (WORDS,),
        )
        .await
        .unwrap();
    for cold in [false, true] {
        for mixed in [false, true] {
            let key = format!("queue-placement:{cold}-{mixed}");
            let content = serde_json::json!({
                "job_id": "job-1", "generation": 1,
                "text": "proj/42: queued 4", "placements": {}
            })
            .to_string();
            attention::push(
                &orch.db.local,
                "job-1",
                &content,
                Wake::Passive,
                Boundary::Event,
                &key,
            )
            .await
            .unwrap();
            if mixed {
                orch.db
                    .local
                    .write(|conn| {
                        Box::pin(async move {
                            for (variant, body) in [
                                ("exact", WORDS.to_owned()),
                                ("prefixed", format!("routing notice: {WORDS}")),
                            ] {
                                cairn_attention::direct::settle_direct_for_job_conn(
                                    conn,
                                    "job-1",
                                    Some("run-1"),
                                    "écho",
                                    &body,
                                    cairn_core::models::DeliveryUrgency::Steer,
                                    &format!("{variant}-{cold}"),
                                    Some(attention::DirectTrigger::Operator("thread-input")),
                                    cairn_core::models::WakeCause::Addressed,
                                )
                                .await?;
                            }
                            Ok(())
                        })
                    })
                    .await
                    .unwrap();
            }
            let pushes = attention::list_pending_live(&orch.db.local, "job-1")
                .await
                .unwrap();
            assert_eq!(pushes.len(), if mixed { 3 } else { 1 });
            let resolved_items = cairn_attention::delivery::render_pushes_resolved_items(
                &cairn_core::internal::attention_host::runtime(&orch),
                &pushes,
            )
            .await;
            let resolved = cairn_attention::delivery::join_rendered_pushes(&resolved_items);
            assert!(resolved.contains("proj/42: queued 4"));
            let event_id = if cold {
                let content = attention::push_event_content_json_with_resolutions(
                    &orch.db.local,
                    &pushes,
                    &resolved,
                )
                .await
                .unwrap();
                let receipts: Vec<_> = pushes.iter().map(Into::into).collect();
                cairn_core::execution::jobs::snapshots::testing::store_attention_push_event(
                    &orch,
                    "run-1",
                    "session-1",
                    cairn_core::execution::jobs::snapshots::AttentionDelivery {
                        content: &content,
                        items: &push_delivery_items(&pushes, &resolved_items),
                    },
                    &receipts,
                    1,
                    None,
                )
                .unwrap()
            } else {
                let carry = insert_attention_push_events(
                    &orch,
                    "run-1",
                    Some("session-1"),
                    &pushes,
                    &resolved_items,
                    &[],
                )
                .await;
                let PushCarry::Carried(event) = carry else {
                    panic!("expected a durable carrying event");
                };
                event.id
            };
            let event_type = orch
                .db
                .local
                .query_opt_text(
                    "SELECT event_type FROM events WHERE id=?1",
                    (event_id.clone(),),
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                event_type,
                if mixed {
                    "attention:briefing"
                } else {
                    "attention:delivery"
                }
            );
            let data = orch
                .db
                .local
                .query_opt_text("SELECT data FROM events WHERE id=?1", (event_id.clone(),))
                .await
                .unwrap()
                .unwrap();
            let event: serde_json::Value = serde_json::from_str(&data).unwrap();
            assert_eq!(event["eventType"], event_type);
            let content: serde_json::Value =
                serde_json::from_str(event["content"].as_str().unwrap()).unwrap();
            assert_eq!(
                content["active"].as_array().unwrap().len(),
                if mixed { 2 } else { 0 }
            );
            let items = event["raw"]["delivery_items"].as_array().unwrap();
            for (push, item) in pushes.iter().zip(items) {
                let range = &item["operator_content_range"];
                if push.key.starts_with("direct:exact-") {
                    assert_eq!(item["operator_message_id"], "thread-input");
                    let rendered = item["content"].as_str().unwrap();
                    let prefix = format!(
                        "Attention update (wake): {}\n\n[Direct message from écho] ",
                        push.content_ref
                    );
                    assert_eq!(rendered, format!("{prefix}{WORDS}"));
                    assert_eq!(
                        range,
                        &serde_json::json!({
                            "start": prefix.len(),
                            "end": prefix.len() + WORDS.len()
                        })
                    );
                } else {
                    assert!(item.get("operator_content_range").is_none());
                    assert!(item.get("operator_message_id").is_none());
                }
            }
            assert!(content["catchup"].as_array().unwrap().is_empty());
            assert!(content["resolved"]
                .as_str()
                .unwrap()
                .contains("proj/42: queued 4"));
            assert!(attention::list_pending(&orch.db.local, "job-1")
                .await
                .unwrap()
                .is_empty());
            assert_eq!(push_rows(&orch.db.local, &key).await[0].3, Some(event_id));
        }
    }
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seed_and_the_handoff_it_was_built_from_are_stored_together_or_not_at_all() {
    let (orch, changes) = orch_with_recorder().await;
    let db = orch.db.local.clone();
    seed_run(&db, "run-1").await;
    db.execute(
        "INSERT INTO session_rollovers (id, job_id, source_session_id, status, trigger,
                 from_run_seq, from_sequence, from_event_id, through_run_seq, through_sequence,
                 through_event_id, through_turn_id, history_revision, summary, backend, created_at)
             VALUES ('x', 'job-1', 'old', 'ready', 'window', 1, 0, 'a', 1, 1, 'b', 't', 0,
                     'the lexer is the cause', 'claude', 1)",
        (),
    )
    .await
    .unwrap();
    let store = |handoff: Option<&'static str>| {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            cairn_core::execution::jobs::snapshots::testing::store_seed_event_with_turn(
                &orch,
                "run-1",
                "session-1",
                "a digest quoting: the lexer is the cause",
                handoff,
                1,
                None,
            )
        })
    };
    let state = || {
        db.query_opt_text(
            "SELECT status || ':' || COALESCE(successor_session_id, '') FROM session_rollovers",
            (),
        )
    };
    let seeds = || {
        db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE event_type = 'user:seed'",
            (),
        )
    };

    assert!(store(None).await.unwrap().unwrap());
    assert_eq!(state().await.unwrap().as_deref(), Some("ready:"));
    changes.lock().unwrap().clear();
    assert!(store(Some("x")).await.unwrap().unwrap());
    assert_eq!(state().await.unwrap().as_deref(), Some("applied:session-1"));
    assert_eq!(events_changes(&changes).len(), 1);
    assert_eq!(seeds().await.unwrap(), Some(2));

    db.execute("UPDATE session_rollovers SET status = 'retired'", ())
        .await
        .unwrap();
    changes.lock().unwrap().clear();
    assert!(!store(Some("x")).await.unwrap().unwrap(), "withdrawn");
    assert_eq!(events_changes(&changes).len(), 0);
    assert_eq!(seeds().await.unwrap(), Some(2), "nothing was stored");

    db.execute_script("DROP TABLE session_rollovers")
        .await
        .unwrap();
    assert!(store(Some("x")).await.unwrap().is_err());
    assert_eq!(
        seeds().await.unwrap(),
        Some(2),
        "the seed went back with it"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_opening_boundary_keeps_the_runs_stamp_and_sorts_before_its_seed() {
    use cairn_core::transcripts::history::{load_job_history, HistoryMode};
    use cairn_core_base::storage::events::history::HistoryReader;

    let (orch, _) = orch_with_recorder().await;
    let db = orch.db.local.clone();
    seed_run(&db, "run-1").await;
    let opened_at = 1;
    {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            insert_session_boundary_sync(
                &orch,
                "run-1",
                Some("session-1"),
                None,
                opened_at,
                serde_json::json!({ "kind": "digest_reseed" }),
            )?;
            cairn_core::execution::jobs::snapshots::testing::store_seed_event_with_turn(
                &orch,
                "run-1",
                "session-1",
                "the seed",
                None,
                opened_at,
                None,
            )?;
            cairn_core::execution::jobs::snapshots::testing::store_user_event_with_turn(
                &orch,
                "run-1",
                "session-1",
                "the trigger",
                opened_at,
                None,
            )
        })
        .await
        .unwrap()
        .unwrap();
    }

    let stored = db
        .query_all(
            "SELECT id, event_type, timestamp, created_at FROM events
                  WHERE run_id = 'run-1' ORDER BY sequence",
            (),
            |row| {
                use cairn_core_base::storage::RowExt;
                Ok((row.text(0)?, row.text(1)?, row.i64(2)?, row.i64(3)?))
            },
        )
        .await
        .unwrap();
    let types: Vec<&str> = stored.iter().map(|row| row.1.as_str()).collect();
    assert_eq!(types, ["system:session_boundary", "user:seed", "user"]);
    let (boundary_timestamp, boundary_created) = (stored[0].2, stored[0].3);
    assert_eq!(boundary_timestamp, i64::from(opened_at));
    assert_eq!(boundary_created, i64::from(opened_at));
    let by_sequence: Vec<String> = stored.iter().map(|row| row.0.clone()).collect();

    let sequence_read: Vec<String> = HistoryReader::new(&db)
        .run_events_after_sequence("run-1", i64::MIN)
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.event.id)
        .collect();
    assert_eq!(sequence_read, by_sequence);
    let chronological: Vec<String> = load_job_history(&db, "job-1", HistoryMode::Active)
        .await
        .unwrap()
        .into_iter()
        .map(|event| event.id)
        .collect();
    assert_eq!(chronological, by_sequence);
}

#[tokio::test]
async fn both_transcript_writers_keep_late_write_metadata_and_content() {
    let (orch, _) = orch_with_recorder().await;
    let db = &orch.db.local;
    seed_run(db, "run-1").await;
    let notice = SideChannelNotice {
        id: "late-async".into(),
        parent_job_id: "job-1".into(),
        child_uri: "cairn://p/proj/42/1/builder/writes/write-1".into(),
        content: "Full outcome\nwith another line".into(),
        origin: SideChannelOrigin::WriteOutcome {
            write: "write-1".into(),
        },
        late_tool_result: Some(cairn_core::internal::orchestrator::wakes::LateToolResult {
            detail_uri: Some("cairn://p/proj/42/1/builder/writes/write-1".into()),
            tool_use_id: Some("write-tool".into()),
            summary: "write outcome: applied".into(),
            is_error: false,
        }),
        created_at: 1,
        delivered_at: None,
        replay_pending: false,
    };
    assert!(
        insert_side_channel_event(&orch, "run-1", Some("session-1"), &notice, false)
            .await
            .is_some()
    );
    let sync_notice = SideChannelNotice {
        id: "late-sync".into(),
        ..notice.clone()
    };
    insert_side_channel_events_sync(&orch, "run-1", Some("session-1"), None, &[sync_notice])
        .unwrap();

    let rows = db
            .query_all(
                "SELECT json_extract(data,'$.raw') FROM events WHERE event_type='system:message' ORDER BY sequence",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
    assert_eq!(rows.len(), 2);
    for (raw, id) in rows.iter().zip(["late-async", "late-sync"]) {
        let raw: serde_json::Value = serde_json::from_str(raw).unwrap();
        assert_eq!(raw["side_channel_notice_id"], id);
        assert_eq!(raw["channel_type"], "write_outcome");
        assert_eq!(raw["content"], notice.content);
        assert_eq!(raw["late_tool_result"], true);
        assert_eq!(raw["detail_uri"], notice.child_uri);
        assert_eq!(raw["tool_use_id"], "write-tool");
        assert_eq!(raw["summary"], "write outcome: applied");
        assert_eq!(raw["is_error"], false);
    }
}
