use super::digest::load_last_event_for_session;
use super::events::{
    load_events_for_run_with_reader, load_events_for_session, load_events_for_session_after_count,
    load_events_for_turn, load_events_limited,
};
use super::projection::{apply_lean_read_projection, list_bodies};
use super::reconcile::reconcile_pool_servers;
use super::skyline::{
    edge_after, lineage_runs_from_edge_sql, load_lineage_events_after_edge, JOB_SKYLINE_RUNS_SQL,
};
use super::window::load_job_run_ordinals;
use super::*;
use crate::agent_process::stream::{ToolUseInfo, TranscriptEvent as StoredTranscriptEvent};
use cairn_db::sql::text_in_list;
use cairn_db::storage::events::history::{
    lineage_run_positions_sql, load_session_lineage_ids, statements::JOB_RUN_ORDINALS, EventFilter,
    HistoryReader,
};
use cairn_db::storage::{LocalDb, RowExt};
use cairn_db::turso::{params, Value};
use cairn_domain::Event;
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;

#[tokio::test]
async fn a_predecessor_server_not_confirmed_stopped_stays_charged() {
    let db = cairn_db::storage::migrated_test_db("pool-server-reconcile.db").await;
    for (id, pid, token) in [
        ("codex-pool-5-0", 100, "t-100"),
        ("codex-pool-5-1", 200, "t-200"),
        ("codex-pool-9-0", 300, "t-300"),
    ] {
        db.execute(
            "INSERT INTO codex_pool_servers(server_id,pool_key,resource_lane,pid,start_token,started_at)
                 VALUES(?1,'k','codex-session-process',?2,?3,1)",
            (id.to_string(), pid, token.to_string()),
        )
        .await
        .unwrap();
    }
    let table = crate::agent_process::orphan::RecordingProcessTable::unable_to_stop(Vec::new())
        .with_start_tokens(vec![(100, "t-100".to_string())]);
    reconcile_pool_servers(&db, &table, 9).await.unwrap();
    let mut left: Vec<String> = cairn_db::storage::pool_servers(&db)
        .await
        .unwrap()
        .into_iter()
        .map(|server| server.server_id)
        .collect();
    left.sort();
    assert_eq!(left, ["codex-pool-5-0", "codex-pool-9-0"]);
    assert_eq!(table.stopped(), [100]);
}

#[tokio::test]
async fn reconcile_leaves_a_dedicated_codex_process_alone() {
    let db = cairn_db::storage::migrated_test_db("dedicated-codex-reconcile.db").await;
    db.execute(
        "INSERT INTO codex_pool_servers(server_id,pool_key,resource_lane,pid,start_token,started_at)
             VALUES('codex-pool-5-0','k','codex-session-process',100,'t-100',1)",
        (),
    )
    .await
    .unwrap();
    let dedicated_session_id = "dedicated-codex-session".to_string();
    seed_run(&db, &dedicated_session_id).await;
    let table = crate::agent_process::orphan::RecordingProcessTable::new(vec![
        (100, "codex app-server --listen stdio://".to_string()),
        (4242, "codex app-server --listen stdio://".to_string()),
    ])
    .with_start_tokens(vec![(100, "t-100".to_string()), (4242, "t".to_string())]);

    reconcile_pool_servers(&db, &table, 9).await.unwrap();
    let reaped = crate::agent_process::orphan::reap_sessions(
        &table,
        std::slice::from_ref(&dedicated_session_id),
    );

    assert!(reaped.is_empty());
    assert_eq!(
        table.stopped(),
        [100],
        "only the recorded predecessor server"
    );
}

async fn seed_run(db: &LocalDb, session_id: &str) {
    db.write(|conn| {
        let session_id = session_id.to_string();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO runs(id, status, session_id, created_at, updated_at)
                     VALUES ('run-1', 'live', ?1, 1, 1)",
                params![session_id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

async fn seed_job_run(db: &LocalDb, session_id: &str) {
    seed_run(db, session_id).await;
    db.write(|conn| {
        let session_id = session_id.to_string();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                     VALUES ('project-1', 'default', 'p', 'p', '/tmp/p', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs(id, project_id, status, created_at, updated_at)
                     VALUES ('job-1', 'project-1', 'running', 1, 1)",
                (),
            )
            .await?;
            conn.execute("UPDATE runs SET job_id = 'job-1' WHERE id = 'run-1'", ())
                .await?;
            conn.execute(
                "UPDATE jobs SET current_session_id = ?1 WHERE id = 'job-1'",
                params![session_id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

async fn insert_event(
    db: &LocalDb,
    id: &str,
    session_id: &str,
    sequence: i32,
    parent_tool_use_id: Option<&str>,
    event: StoredTranscriptEvent,
) {
    let data = serde_json::to_string(&event).unwrap();
    let event_type = event.event_type.clone();
    db.write(|conn| {
        let id = id.to_string();
        let session_id = session_id.to_string();
        let parent_tool_use_id = parent_tool_use_id.map(ToString::to_string);
        let data = data.clone();
        let event_type = event_type.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO events(
                        id, run_id, session_id, sequence, timestamp, event_type, data,
                        parent_tool_use_id, created_at, thinking_tokens
                     ) VALUES (?1, 'run-1', ?2, ?3, ?3, ?4, ?5, ?6, ?3, NULL)",
                params![
                    id.as_str(),
                    session_id.as_str(),
                    i64::from(sequence),
                    event_type.as_str(),
                    data.as_str(),
                    parent_tool_use_id.as_deref()
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

fn assistant_event(
    content: Option<&str>,
    thinking: Option<&str>,
    tool_uses: Option<Vec<ToolUseInfo>>,
) -> StoredTranscriptEvent {
    StoredTranscriptEvent {
        event_type: "assistant".to_string(),
        session_id: Some("sess-1".to_string()),
        parent_tool_use_id: None,
        content: content.map(ToString::to_string),
        thinking: thinking.map(ToString::to_string),
        tool_name: None,
        tool_input: None,
        tool_uses,
        tool_use_id: None,
        tool_result: None,
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw: None,
    }
}

fn tool_result(tool_use_id: &str) -> StoredTranscriptEvent {
    StoredTranscriptEvent {
        event_type: "tool_result".to_string(),
        session_id: Some("sess-1".to_string()),
        parent_tool_use_id: None,
        content: None,
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: Some(tool_use_id.to_string()),
        tool_result: Some("done".to_string()),
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw: None,
    }
}

#[tokio::test]
async fn event_read_surfaces_cost_usd() {
    let db = cairn_db::storage::migrated_test_db("event-cost-usd.db").await;
    seed_run(&db, "sess-1").await;
    db.write(|conn| {
        Box::pin(async move {
            conn.execute(
                "INSERT INTO events(
                        id, run_id, session_id, sequence, timestamp, event_type, data,
                        created_at, cost_usd
                     ) VALUES
                        ('e-cost', 'run-1', 'sess-1', 1, 1, 'result:success', '{}', 1, 0.0023),
                        ('e-free', 'run-1', 'sess-1', 2, 2, 'assistant', '{}', 2, NULL)",
                (),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();

    let events = load_events_for_run_with_reader(&mut HistoryReader::new(&db), "run-1")
        .await
        .unwrap();
    let cost = events
        .iter()
        .find(|e| e.id == "e-cost")
        .expect("cost event");
    let free = events
        .iter()
        .find(|e| e.id == "e-free")
        .expect("free event");
    assert_eq!(cost.cost_usd, Some(0.0023));
    assert_eq!(free.cost_usd, None);
}

async fn pending_tool_digest(
    db_name: &str,
    name: &str,
    input: serde_json::Value,
) -> LastEventDigest {
    let db = cairn_db::storage::migrated_test_db(db_name).await;
    seed_run(&db, "sess-1").await;
    insert_event(
        &db,
        "event-1",
        "sess-1",
        1,
        None,
        assistant_event(
            None,
            None,
            Some(vec![ToolUseInfo {
                id: "tool-1".to_string(),
                name: name.to_string(),
                input,
            }]),
        ),
    )
    .await;
    load_last_event_for_session(&db, "sess-1")
        .await
        .unwrap()
        .expect("digest")
}

#[tokio::test]
async fn last_event_for_session_returns_pending_tool() {
    let digest = pending_tool_digest(
        "last-event-pending-tool.db",
        "mcp__cairn__read",
        json!({"paths": ["file:src/lib.rs"]}),
    )
    .await;
    assert_eq!(digest.kind, "tool");
    assert_eq!(digest.content, "file:src/lib.rs");
    assert_eq!(digest.tool_name.as_deref(), Some("mcp__cairn__read"));
    assert!(digest.is_pending);
}

#[tokio::test]
async fn pending_batch_read_names_its_first_path_and_counts_the_rest() {
    let digest = pending_tool_digest(
        "last-event-pending-batch-read.db",
        "mcp__cairn__read",
        json!({"paths": ["cairn://p/cairn/7558/1/coordinator/board", "file:src/lib.rs"]}),
    )
    .await;
    assert_eq!(
        digest.content,
        "cairn://p/cairn/7558/1/coordinator/board +1"
    );
}

#[tokio::test]
async fn pending_run_reads_as_its_item_description() {
    let digest = pending_tool_digest(
        "last-event-pending-run.db",
        "mcp__cairn__run",
        json!({"commands": [{
            "command": "bun run test:frontend src/hooks",
            "description": "run the hooks tests",
        }]}),
    )
    .await;
    assert_eq!(digest.content, "run the hooks tests");
}

#[tokio::test]
async fn pending_tool_without_strings_has_empty_content_not_its_name() {
    let digest = pending_tool_digest(
        "last-event-pending-unknown.db",
        "mcp__other__frobnicate",
        json!({"count": 3, "items": [1, 2]}),
    )
    .await;
    assert_eq!(digest.content, "");
    assert_eq!(digest.tool_name.as_deref(), Some("mcp__other__frobnicate"));
}

#[tokio::test]
async fn last_event_for_session_prefers_message_after_completed_tool() {
    let db = cairn_db::storage::migrated_test_db("last-event-message.db").await;
    seed_run(&db, "sess-1").await;
    insert_event(
        &db,
        "event-1",
        "sess-1",
        1,
        None,
        assistant_event(
            None,
            None,
            Some(vec![ToolUseInfo {
                id: "tool-1".to_string(),
                name: "read".to_string(),
                input: json!({}),
            }]),
        ),
    )
    .await;
    insert_event(&db, "event-2", "sess-1", 2, None, tool_result("tool-1")).await;
    insert_event(
        &db,
        "event-3",
        "sess-1",
        3,
        None,
        assistant_event(Some("all done"), None, None),
    )
    .await;

    let digest = load_last_event_for_session(&db, "sess-1")
        .await
        .unwrap()
        .expect("digest");
    assert_eq!(digest.kind, "message");
    assert_eq!(digest.content, "all done");
    assert!(!digest.is_pending);
}

#[tokio::test]
async fn last_event_for_session_handles_empty_and_parent_tagged_task_events() {
    let db = cairn_db::storage::migrated_test_db("last-event-empty.db").await;
    seed_run(&db, "sess-1").await;
    assert!(load_last_event_for_session(&db, "sess-1")
        .await
        .unwrap()
        .is_none());

    insert_event(
        &db,
        "event-1",
        "sess-1",
        1,
        Some("parent-tool"),
        assistant_event(Some("child task work"), None, None),
    )
    .await;
    let digest = load_last_event_for_session(&db, "sess-1")
        .await
        .unwrap()
        .expect("parent-tagged task event should count within its own session");
    assert_eq!(digest.kind, "message");
    assert_eq!(digest.content, "child task work");
}

async fn archive_event_zstd(db: &LocalDb, id: &str, original: &str) {
    let blob = cairn_db::storage::compress(original.as_bytes()).unwrap();
    let id = id.to_string();
    db.write(move |conn| {
        let id = id.clone();
        let blob = blob.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE events SET storage_mode = 'zstd',
                         data = '{\"eventType\":\"assistant\",\"archived\":\"zstd\"}',
                         data_blob = ?1, codec = 'zstd_v1'
                     WHERE id = ?2",
                params![blob, id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn transcript_tail_reconstructs_archived_events() {
    let db = cairn_db::storage::migrated_test_db("session-delta-archived.db").await;
    seed_job_run(&db, "sess-1").await;
    let original =
        serde_json::to_string(&assistant_event(Some("hello world"), None, None)).unwrap();
    insert_event(
        &db,
        "event-1",
        "sess-1",
        1,
        None,
        assistant_event(Some("hello world"), None, None),
    )
    .await;
    archive_event_zstd(&db, "event-1", &original).await;

    let events = list_job_transcript_window(
        &db,
        "job-1",
        TranscriptWindow::Tail {
            limit: TRANSCRIPT_PAGE_LIMIT,
        },
    )
    .await
    .unwrap()
    .events;
    assert_eq!(events.len(), 1);
    assert_eq!(
        events[0].data, original,
        "archived event must reconstruct to its original data, got the stub"
    );
    assert!(events[0].data.contains("hello world"));
}

#[tokio::test]
async fn transcript_delta_followup_succeeds_with_archival_columns() {
    let db = cairn_db::storage::migrated_test_db("session-delta-followup.db").await;
    seed_job_run(&db, "sess-1").await;
    insert_event(
        &db,
        "event-1",
        "sess-1",
        1,
        None,
        assistant_event(Some("first"), None, None),
    )
    .await;
    let cursor = page(&db, TranscriptWindow::Tail { limit: 1 })
        .await
        .last_rowid
        .unwrap();

    insert_event(
        &db,
        "event-2",
        "sess-1",
        2,
        None,
        assistant_event(Some("second"), None, None),
    )
    .await;

    let baseline = db.statement_count();
    let delta = page(&db, TranscriptWindow::After { rowid: cursor }).await;
    let baseline_cost = db.statement_count() - baseline;
    assert_eq!(window_ids(&delta), ["event-2"]);
    assert!(delta.last_rowid.unwrap() > cursor);

    db.execute_script(
        "WITH RECURSIVE series(n) AS (
                 SELECT 1 UNION ALL SELECT n + 1 FROM series WHERE n < 64
             )
             INSERT INTO runs(id, job_id, status, created_at, updated_at)
             SELECT 'quiet-' || n, 'job-1', 'exited', 1, 1 FROM series;
             INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
             SELECT 'event-' || id, id, 0, 1, 'assistant', '{}', 1
             FROM runs WHERE job_id = 'job-1' AND id LIKE 'quiet-%';",
    )
    .await
    .unwrap();
    let cursor = page(&db, TranscriptWindow::Tail { limit: 1 })
        .await
        .last_rowid
        .unwrap();
    insert_event(
        &db,
        "event-3",
        "sess-1",
        3,
        None,
        assistant_event(Some("new"), None, None),
    )
    .await;
    let before = db.statement_count();
    let delta = page(&db, TranscriptWindow::After { rowid: cursor }).await;
    assert_eq!(window_ids(&delta), ["event-3"]);
    assert_eq!(
        db.statement_count() - before,
        baseline_cost,
        "quiet runs must not add event reads"
    );
}

#[tokio::test]
async fn last_event_for_session_reads_bounded_tail() {
    let db = cairn_db::storage::migrated_test_db("last-event-tail.db").await;
    seed_run(&db, "sess-1").await;
    for sequence in 1..=70 {
        insert_event(
            &db,
            &format!("event-{sequence}"),
            "sess-1",
            sequence,
            None,
            assistant_event(Some(&format!("message {sequence}")), None, None),
        )
        .await;
    }

    let digest = load_last_event_for_session(&db, "sess-1")
        .await
        .unwrap()
        .expect("digest");
    assert_eq!(digest.kind, "message");
    assert_eq!(digest.content, "message 70");
}

fn read_assistant(tool_use_id: &str, path: &str) -> StoredTranscriptEvent {
    assistant_event(
        None,
        None,
        Some(vec![ToolUseInfo {
            id: tool_use_id.to_string(),
            name: "mcp__cairn__read".to_string(),
            input: json!({ "paths": [path] }),
        }]),
    )
}

fn result_with_body(tool_use_id: &str, body: &str) -> StoredTranscriptEvent {
    let mut event = tool_result(tool_use_id);
    event.tool_result = Some(body.to_string());
    event
}

#[tokio::test]
async fn lean_projection_strips_read_body_and_attaches_segments() {
    let db = cairn_db::storage::migrated_test_db("lean-projection-strip.db").await;
    seed_run(&db, "sess-1").await;
    insert_event(
        &db,
        "a1",
        "sess-1",
        1,
        None,
        read_assistant("t1", "file:a.rs"),
    )
    .await;
    insert_event(
        &db,
        "r1",
        "sess-1",
        2,
        None,
        result_with_body("t1", "=== file:a.rs ===\nfn main() { println!(\"hi\"); }"),
    )
    .await;
    insert_event(
        &db,
        "a2",
        "sess-1",
        3,
        None,
        assistant_event(
            None,
            None,
            Some(vec![ToolUseInfo {
                id: "t2".to_string(),
                name: "mcp__cairn__run".to_string(),
                input: json!({}),
            }]),
        ),
    )
    .await;
    insert_event(
        &db,
        "r2",
        "sess-1",
        4,
        None,
        result_with_body("t2", "ran ok"),
    )
    .await;

    let (mut events, _) = load_events_for_session(&db, "sess-1".to_string())
        .await
        .unwrap();
    apply_lean_read_projection(&db, &mut HistoryReader::new(&db), &mut events)
        .await
        .unwrap();

    let read_event = events.iter().find(|e| e.id == "r1").expect("read result");
    let segments = read_event
        .read_segments
        .as_ref()
        .expect("read result carries segments");
    assert_eq!(segments.len(), 1);
    assert_eq!(segments[0].target, "file:a.rs");
    assert!(segments[0].tokens > 0);
    let read_data: serde_json::Value = serde_json::from_str(&read_event.data).unwrap();
    assert!(
        read_data
            .get("toolResult")
            .map(|v| v.is_null())
            .unwrap_or(true),
        "read body must be stripped from the projected data"
    );

    let run_event = events.iter().find(|e| e.id == "r2").expect("run result");
    assert!(run_event.read_segments.is_none());
    let run_data: serde_json::Value = serde_json::from_str(&run_event.data).unwrap();
    assert_eq!(
        run_data.get("toolResult").and_then(|v| v.as_str()),
        Some("ran ok"),
        "non-read result bodies must flow through untouched"
    );
}

async fn insert_turn(db: &LocalDb, turn_id: &str, sequence: i64) {
    db.execute(
        "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
             VALUES (?1, 'sess-1', 'run-1', 'job-1', ?2, 'complete', 1, 1)",
        params![turn_id, sequence],
    )
    .await
    .unwrap();
}

async fn insert_turn_event(db: &LocalDb, id: &str, sequence: i64, turn_id: &str) {
    db.execute(
        "INSERT INTO events(
                id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at
             ) VALUES (?1, 'run-1', 'sess-1', ?2, ?3, ?3, 'assistant', '{\"eventType\":\"assistant\"}', ?3)",
        params![id, turn_id, sequence],
    )
    .await
    .unwrap();
}

fn window_ids(window: &JobTranscriptWindow) -> Vec<&str> {
    window
        .events
        .iter()
        .map(|event| event.id.as_str())
        .collect()
}

async fn page(db: &LocalDb, window: TranscriptWindow) -> JobTranscriptWindow {
    list_job_transcript_window(db, "job-1", window)
        .await
        .unwrap()
}

#[tokio::test]
async fn transcript_page_snaps_to_turn_start_within_twice_the_limit() {
    let db = cairn_db::storage::migrated_test_db("transcript-turn-snap.db").await;
    seed_job_run(&db, "sess-1").await;
    insert_turn(&db, "turn-a", 1).await;
    insert_turn(&db, "turn-b", 2).await;
    for sequence in 1..=2 {
        insert_turn_event(&db, &format!("e{sequence}"), sequence, "turn-a").await;
    }
    for sequence in 3..=8 {
        insert_turn_event(&db, &format!("e{sequence}"), sequence, "turn-b").await;
    }

    let tail = page(&db, TranscriptWindow::Tail { limit: 2 }).await;
    assert_eq!(window_ids(&tail), vec!["e5", "e6", "e7", "e8"]);
    assert_eq!(
        tail.older,
        Some(TranscriptPosition {
            run_seq: 1,
            sequence: 5
        })
    );
    assert_eq!(tail.run_ordinals.get("run-1"), Some(&1));

    let older = page(
        &db,
        TranscriptWindow::Before {
            position: tail.older.unwrap(),
            limit: 2,
        },
    )
    .await;
    assert_eq!(window_ids(&older), vec!["e3", "e4"]);
    assert_eq!(
        older.last_rowid, None,
        "an older page leaves the forward cursor"
    );

    let oldest = page(
        &db,
        TranscriptWindow::Before {
            position: older.older.unwrap(),
            limit: 2,
        },
    )
    .await;
    assert_eq!(window_ids(&oldest), vec!["e1", "e2"]);

    let past_head = page(
        &db,
        TranscriptWindow::Before {
            position: oldest.older.unwrap(),
            limit: 2,
        },
    )
    .await;
    assert!(past_head.events.is_empty());
    assert_eq!(past_head.older, None);

    let whole = page(&db, TranscriptWindow::Tail { limit: 5 }).await;
    assert_eq!(window_ids(&whole), vec!["e3", "e4", "e5", "e6", "e7", "e8"]);
}

#[tokio::test]
async fn every_window_carries_the_live_handoffs_and_only_those() {
    let db = cairn_db::storage::migrated_test_db("transcript-rollovers.db").await;
    seed_job_run(&db, "sess-1").await;
    insert_turn(&db, "turn-a", 1).await;
    for sequence in 1..=6 {
        insert_turn_event(&db, &format!("e{sequence}"), sequence, "turn-a").await;
    }
    for (id, status, source) in [
        ("live", "applied", "s-a"),
        ("waiting", "ready", "s-b"),
        ("writing", "pending", "s-c"),
        ("edited", "retired", "s-d"),
    ] {
        db.execute(
            "INSERT INTO session_rollovers (id, job_id, source_session_id, successor_session_id,
                     status, trigger, from_run_seq, from_sequence, from_event_id, through_run_seq,
                     through_sequence, through_event_id, through_turn_id, history_revision,
                     summary, backend, created_at)
                 VALUES (?1, 'job-1', ?3, 'sess-1', ?2, 'window', 1, 1, 'e1', 1, 3, 'e3', 'turn-a',
                         0, 'the handoff', 'claude', 1)",
            params![id, status, source],
        )
        .await
        .unwrap();
    }
    let tail = page(&db, TranscriptWindow::Tail { limit: 2 }).await;
    let expected = vec![TranscriptRollover {
        id: "live".into(),
        from: TranscriptPosition {
            run_seq: 1,
            sequence: 1,
        },
        through: TranscriptPosition {
            run_seq: 1,
            sequence: 3,
        },
        unseen_runs: Vec::new(),
        summary: "the handoff".into(),
        successor_session_id: Some("sess-1".into()),
    }];
    assert_eq!(tail.rollovers, expected);
    let before = TranscriptWindow::Before {
        position: TranscriptPosition {
            run_seq: 1,
            sequence: 3,
        },
        limit: 2,
    };
    assert_eq!(page(&db, before).await.rollovers, expected);
    let after = TranscriptWindow::After {
        rowid: tail.last_rowid.unwrap(),
    };
    let delta = page(&db, after).await;
    assert!(delta.events.is_empty());
    assert_eq!(delta.rollovers, expected);

    db.execute(
        "UPDATE session_rollovers SET status = 'retired' WHERE id = 'live'",
        (),
    )
    .await
    .unwrap();
    assert!(page(&db, after).await.rollovers.is_empty());
}

#[tokio::test]
async fn a_handoff_names_the_runs_its_session_never_saw() {
    let db = cairn_db::storage::migrated_test_db("transcript-unseen-runs.db").await;
    seed_job_run(&db, "sess-1").await;
    db.execute_script(
        "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES ('sess-2', 'job-1', 'claude', 'closed', 2, 2, 2);
             INSERT INTO runs(id, job_id, session_id, status, run_seq, created_at, updated_at)
             VALUES ('run-2', 'job-1', 'sess-2', 'exited', 2, 2, 2),
                    ('run-3', 'job-1', NULL, 'crashed', 3, 3, 3),
                    ('run-4', 'job-1', 'sess-1', 'exited', 4, 4, 4);
             INSERT INTO session_rollovers (id, job_id, source_session_id, successor_session_id,
                 status, trigger, from_run_seq, from_sequence, from_event_id, through_run_seq,
                 through_sequence, through_event_id, through_turn_id, history_revision,
                 summary, backend, created_at)
             VALUES ('returned', 'job-1', 'sess-1', 'next', 'applied', 'window', 1, 1, 'a', 4, 3, 'b',
                     't', 0, 'the handoff', 'claude', 1),
                    ('carried', 'job-1', 'sess-2', 'later', 'applied', 'window', 1, 2, 'a', 2, 3, 'b',
                     't', 0, 'the handoff', 'claude', 1);",
    )
    .await
    .unwrap();
    let unseen: HashMap<_, _> = page(&db, TranscriptWindow::Tail { limit: 2 })
        .await
        .rollovers
        .into_iter()
        .map(|rollover| (rollover.id, rollover.unseen_runs))
        .collect();
    assert_eq!(unseen["returned"], vec![2, 3]);
    assert_eq!(
        unseen["carried"],
        Vec::<i64>::new(),
        "turns carried over from the session before stay covered"
    );
}

async fn insert_row(db: &LocalDb, id: &str, run: &str, session: &str, sequence: i64, data: &str) {
    let event_type: String = serde_json::from_str::<serde_json::Value>(data).unwrap()["eventType"]
        .as_str()
        .unwrap()
        .to_string();
    db.execute(
        "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
             VALUES (?1, ?2, ?3, ?4, ?4, ?5, ?6, ?4)",
        params![id, run, session, sequence, event_type.as_str(), data],
    )
    .await
    .unwrap();
}

fn message(event_type: &str, content: &str) -> String {
    json!({"eventType": event_type, "content": content}).to_string()
}

async fn seed_replacement_lineage(db: &LocalDb) {
    seed_job_run(db, "sess-1").await;
    db.execute_script(
        "INSERT INTO sessions(id,job_id,status,created_at,updated_at) VALUES ('sess-1','job-1','closed',1,1);
             INSERT INTO sessions(id,job_id,status,parent_session_id,created_at,updated_at)
             VALUES ('sess-2','job-1','open','sess-1',2,2);
             UPDATE sessions SET replaced_by_id = 'sess-2' WHERE id = 'sess-1';
             INSERT INTO runs(id,job_id,status,session_id,created_at,updated_at)
             VALUES ('run-2','job-1','live','sess-2',2,2);
             UPDATE jobs SET current_session_id = 'sess-2' WHERE id = 'job-1';",
    )
    .await
    .unwrap();
}

async fn seed_replaced_history(db: &LocalDb) {
    seed_replacement_lineage(db).await;
    let carrier = json!({
        "eventType": "attention:briefing",
        "content": "two messages",
        "raw": {
            "delivery_items": [
                {"event_type": "user", "content": "kept first"},
                {"event_type": "user", "content": "typo"}
            ],
            "attention_push_ids": ["p1", "p2"]
        }
    })
    .to_string();
    insert_row(db, "A", "run-1", "sess-1", 1, &message("user", "A")).await;
    insert_row(
        db,
        "A-ans",
        "run-1",
        "sess-1",
        2,
        &message("assistant", "a"),
    )
    .await;
    insert_row(db, "B", "run-1", "sess-1", 3, &carrier).await;
    insert_row(
        db,
        "B-ans",
        "run-1",
        "sess-1",
        4,
        &message("assistant", "b"),
    )
    .await;
    insert_row(db, "C", "run-2", "sess-2", 1, &message("user", "fixed")).await;
    insert_row(
        db,
        "C-ans",
        "run-2",
        "sess-2",
        2,
        &message("assistant", "c"),
    )
    .await;
}

async fn seed_inverted_opening_replacement(db: &LocalDb) {
    seed_replacement_lineage(db).await;
    insert_row(
        db,
        "boundary",
        "run-1",
        "sess-1",
        0,
        &message("system:session_boundary", ""),
    )
    .await;
    insert_row(
        db,
        "seed",
        "run-1",
        "sess-1",
        1,
        &message("user:seed", "retained"),
    )
    .await;
    insert_row(
        db,
        "original",
        "run-1",
        "sess-1",
        2,
        &message("user", "typo"),
    )
    .await;
    insert_row(
        db,
        "correction",
        "run-2",
        "sess-2",
        0,
        &message("user", "fixed"),
    )
    .await;
    db.execute_script(
        "UPDATE events SET timestamp = 4, created_at = 4 WHERE id = 'boundary';
             INSERT INTO message_replacements
             (id,job_id,idempotency_key,request_payload,expected_history_revision,send_generation,
              target_delivery_id,target_revision,captured_turn_id,old_session_id,replacement_payload,
              cut_event_id,cut_item_ordinal,abandoned_event_ids,continuation,stage,new_session_id,
              new_turn_id,new_run_id,replacement_event_id,installed_revision,created_at)
             VALUES ('op-1','job-1','key','{}',0,0,'delivery',0,'turn','sess-1','{}',
                     'original',0,'[\"original\"]','{}','installed','sess-2','turn-2',
                     'run-2','correction',1,5);"
    ).await.unwrap();
}

#[tokio::test]
async fn an_inverted_opening_boundary_stays_visible_in_every_history_reader() {
    use cairn_db::storage::events::job_history::{load_job_history, HistoryMode};

    let db = cairn_db::storage::migrated_test_db("transcript-inverted-opening.db").await;
    seed_inverted_opening_replacement(&db).await;
    let mut request = TranscriptWindow::Tail { limit: 1 };
    let mut pane_ids = Vec::new();
    loop {
        let window = page(&db, request).await;
        assert_eq!(window.history_revision, 1);
        assert_eq!(window.history_notice, None);
        pane_ids.extend(window.events.into_iter().rev().map(|event| event.id));
        let Some(position) = window.older else { break };
        request = TranscriptWindow::Before { position, limit: 1 };
    }
    pane_ids.reverse();
    assert_eq!(pane_ids, ["boundary", "seed", "correction"]);
    assert_eq!(
        locate_job_event(&db, "job-1", "correction").await.unwrap(),
        Some(position(1, 2))
    );
    assert_eq!(
        locate_job_event(&db, "job-1", "original").await.unwrap(),
        None
    );

    let full = load_job_history(&db, "job-1", HistoryMode::Active)
        .await
        .unwrap();
    let full_ids: Vec<_> = full.into_iter().map(|event| event.id).collect();
    assert_eq!(pane_ids, full_ids);
}

async fn install_replacement(db: &LocalDb, cut_item_ordinal: i64, corrected: &str) {
    install_replacement_with(db, cut_item_ordinal, corrected, r#"["A-ans","B","B-ans"]"#).await;
}

async fn install_replacement_with(
    db: &LocalDb,
    cut_item_ordinal: i64,
    corrected: &str,
    suffix: &str,
) {
    db.execute(
        "INSERT INTO message_replacements
             (id,job_id,idempotency_key,request_payload,expected_history_revision,send_generation,
              target_delivery_id,target_revision,captured_turn_id,old_session_id,replacement_payload,
              cut_event_id,cut_item_ordinal,abandoned_event_ids,continuation,stage,new_session_id,
              new_turn_id,new_run_id,replacement_event_id,installed_revision,created_at,
              context_cut_event_id,effects_notice)
             VALUES ('op-1','job-1','key','{}',0,0,'delivery',0,'turn','sess-1','{}',
                     'B',?1,?3,'{}','installed','sess-2','turn-2',
                     'run-2',?2,1,3,'A-ans','EFFECTS_NOTICE')",
        params![cut_item_ordinal, corrected, suffix],
    )
    .await
    .unwrap();
}

fn position(run_seq: i64, sequence: i64) -> TranscriptPosition {
    TranscriptPosition { run_seq, sequence }
}

#[tokio::test]
async fn a_replacement_rewrites_every_window_at_its_revision() {
    let db = cairn_db::storage::migrated_test_db("transcript-active-history.db").await;
    seed_replaced_history(&db).await;
    let before = page(&db, TranscriptWindow::Tail { limit: 500 }).await;
    assert_eq!(before.history_revision, 0);
    assert!(window_ids(&before).contains(&"B"));
    assert!(before.logical_positions.is_empty());

    install_replacement(&db, 1, "C").await;
    insert_row(
        &db,
        "B-late",
        "run-1",
        "sess-1",
        5,
        &message("tool_result", "late"),
    )
    .await;
    let active = vec!["A", "B:item:0", "op-1:effects", "C", "C-ans"];

    let tail = page(&db, TranscriptWindow::Tail { limit: 500 }).await;
    assert_eq!(tail.history_revision, 1);
    assert_eq!(window_ids(&tail), active);
    let slot = |item| LogicalPosition {
        run_seq: 1,
        sequence: 3,
        item,
    };
    assert_eq!(tail.logical_positions.len(), 3);
    assert_eq!(tail.logical_positions["op-1:effects"], slot(1));
    let notice = tail
        .events
        .iter()
        .find(|event| event.id == "op-1:effects")
        .unwrap();
    assert_eq!(notice.event_type, "system:message");
    assert!(notice.data.contains("EFFECTS_NOTICE"));
    assert_eq!(tail.logical_positions["B:item:0"], slot(0));
    assert_eq!(tail.logical_positions["C"], slot(2));
    let corrected = tail.events.iter().find(|event| event.id == "C").unwrap();
    assert_eq!(
        (corrected.run_id.as_str(), corrected.sequence),
        ("run-2", 1)
    );
    assert!(tail.events[1].data.contains("kept first"));

    let canonical = cairn_db::storage::events::job_history::load_job_history(
        &db,
        "job-1",
        cairn_db::storage::message_replacements::HistoryMode::Active,
    )
    .await
    .unwrap();
    let canonical: Vec<&str> = canonical.iter().map(|event| event.id.as_str()).collect();
    assert_eq!(canonical, active);

    let newest = page(&db, TranscriptWindow::Tail { limit: 1 }).await;
    let mut stitched: Vec<String> = window_ids(&newest)
        .iter()
        .map(|id| id.to_string())
        .collect();
    let mut older = newest.older;
    while let Some(position) = older {
        let window = page(&db, TranscriptWindow::Before { position, limit: 1 }).await;
        assert_eq!(window.history_revision, 1);
        let mut ids: Vec<String> = window_ids(&window)
            .iter()
            .map(|id| id.to_string())
            .collect();
        ids.append(&mut stitched);
        stitched = ids;
        older = window.older;
    }
    assert_eq!(stitched, active);

    for (event, expected) in [
        ("A", Some(position(1, 1))),
        ("B:item:0", Some(position(1, 3))),
        ("op-1:effects", Some(position(1, 3))),
        ("A-ans", None),
        ("C", Some(position(1, 3))),
        ("C-ans", Some(position(2, 2))),
        ("B", None),
        ("B-ans", None),
        ("B-late", None),
    ] {
        assert_eq!(
            locate_job_event(&db, "job-1", event).await.unwrap(),
            expected,
            "{event}"
        );
    }

    let delta = page(&db, TranscriptWindow::After { rowid: 0 }).await;
    assert_eq!(delta.history_revision, 1);
    assert_eq!(window_ids(&delta), vec!["A", "C", "C-ans"]);
    assert_eq!(delta.logical_positions["C"], slot(2));
}

#[tokio::test]
async fn a_refuted_journal_shows_physical_history_with_a_notice() {
    for (case, corrected, suffix) in [
        (
            "absent-correction",
            "never-written",
            r#"["A-ans","B","B-ans"]"#,
        ),
        ("before-context", "C", r#"["A","A-ans","B","B-ans"]"#),
    ] {
        let db =
            cairn_db::storage::migrated_test_db(&format!("transcript-refuted-{case}.db")).await;
        seed_replaced_history(&db).await;
        let before = page(&db, TranscriptWindow::Tail { limit: 500 }).await;
        assert_eq!(before.history_notice, None, "{case}");
        let physical: Vec<String> = window_ids(&before)
            .iter()
            .map(|id| id.to_string())
            .collect();

        install_replacement_with(&db, 1, corrected, suffix).await;
        let tail = page(&db, TranscriptWindow::Tail { limit: 500 }).await;
        assert_eq!(window_ids(&tail), physical, "{case}");
        assert_eq!(tail.history_revision, 1, "{case}");
        assert_eq!(
            tail.history_notice.as_deref(),
            Some(HISTORY_FALLBACK_NOTICE),
            "{case}"
        );
        assert!(tail.logical_positions.is_empty(), "{case}");

        let older = page(
            &db,
            TranscriptWindow::Before {
                position: position(2, 1),
                limit: 500,
            },
        )
        .await;
        assert_eq!(older.history_revision, 1, "{case}");
        assert!(older.history_notice.is_some(), "{case}");
        assert_eq!(
            window_ids(&older),
            vec!["A", "A-ans", "B", "B-ans"],
            "{case}"
        );

        let delta = page(&db, TranscriptWindow::After { rowid: 0 }).await;
        assert_eq!(delta.history_revision, 1, "{case}");
        assert_eq!(window_ids(&delta), physical, "{case}");

        for (event, expected) in [("A", position(1, 1)), ("B", position(1, 3))] {
            assert_eq!(
                locate_job_event(&db, "job-1", event).await.unwrap(),
                Some(expected),
                "{case} {event}"
            );
        }
    }
}

#[tokio::test]
async fn an_unreadable_journal_still_fails_the_read() {
    let db = cairn_db::storage::migrated_test_db("transcript-unreadable-journal.db").await;
    seed_replaced_history(&db).await;
    install_replacement_with(&db, 1, "C", "not a suffix").await;
    assert!(
        list_job_transcript_window(&db, "job-1", TranscriptWindow::Tail { limit: 500 })
            .await
            .is_err()
    );
    assert!(locate_job_event(&db, "job-1", "A").await.is_err());
}

#[tokio::test]
async fn transcript_window_withholds_unrendered_bodies() {
    let db = Arc::new(cairn_db::storage::migrated_test_db("transcript-withhold.db").await);
    seed_job_run(&db, "sess-1").await;
    let typed = |event_type: &str, content: &str| {
        let mut event = assistant_event(Some(content), None, None);
        event.event_type = event_type.to_string();
        event
    };
    insert_event(
        &db,
        "seed",
        "sess-1",
        1,
        None,
        typed("user:seed", "PRIOR DIGEST"),
    )
    .await;
    insert_event(
        &db,
        "init",
        "sess-1",
        2,
        None,
        typed("system:init", "init body"),
    )
    .await;
    insert_event(
        &db,
        "status",
        "sess-1",
        3,
        None,
        typed("system:status", "status body"),
    )
    .await;
    insert_event(&db, "asst", "sess-1", 4, None, typed("assistant", "hello")).await;
    insert_event(
        &db,
        "res",
        "sess-1",
        5,
        None,
        typed("result:success", "final"),
    )
    .await;
    let seed_original = serde_json::to_string(&typed("user:seed", "PRIOR DIGEST")).unwrap();
    archive_event_zstd(&db, "seed", &seed_original).await;

    let tail = page(
        &db,
        TranscriptWindow::Tail {
            limit: TRANSCRIPT_PAGE_LIMIT,
        },
    )
    .await;
    assert_eq!(
        window_ids(&tail),
        vec!["seed", "init", "status", "asst", "res"]
    );
    for event in &tail.events {
        let data: serde_json::Value = serde_json::from_str(&event.data).unwrap();
        assert_eq!(data["eventType"], event.event_type.as_str());
        if event.id == "asst" {
            assert_eq!(data["content"], "hello");
            assert!(data.get("bodyWithheld").is_none());
        } else {
            assert_eq!(data["bodyWithheld"], true, "{} keeps its body", event.id);
            assert!(data.get("content").is_none(), "{} keeps its body", event.id);
            assert_eq!(data["sessionId"], "sess-1");
            assert!(event.storage_mode.is_none() && event.data_blob.is_none());
        }
    }

    let seed = load_event_by_id(db.clone(), "run-1", "seed")
        .unwrap()
        .unwrap();
    assert_eq!(
        seed.data, seed_original,
        "the detail fetch restores the archived body"
    );
    let result = load_event_by_id(db, "run-1", "res").unwrap().unwrap();
    assert!(result.data.contains("final"));
}

async fn every_app_read(db: &Arc<LocalDb>) -> Vec<String> {
    let mut reads = Vec::new();
    let tail = page(db, TranscriptWindow::Tail { limit: 2 }).await;
    reads.push(format!(
        "tail {:?} {:?} {:?}",
        tail.events, tail.last_rowid, tail.older
    ));
    let mut older = tail.older;
    while let Some(position) = older {
        let window = page(db, TranscriptWindow::Before { position, limit: 2 }).await;
        reads.push(format!("before {:?} {:?}", window.events, window.older));
        older = window.older;
    }
    let delta = page(db, TranscriptWindow::After { rowid: 0 }).await;
    reads.push(format!("after {:?} {:?}", delta.events, delta.last_rowid));

    reads.push(format!(
        "session {:?}",
        list_events_for_session(db.clone(), "sess-2").unwrap()
    ));
    reads.push(format!(
        "after count {:?}",
        list_events_for_session_after_count(db.clone(), "sess-2", 1).unwrap()
    ));
    reads.push(format!(
        "run {:?}",
        list_events(db.clone(), "run-1").unwrap()
    ));
    reads.push(format!(
        "limited {:?}",
        list_events_limited(db.clone(), "run-1", 2, 1).unwrap()
    ));
    reads.push(format!(
        "turn {:?}",
        list_events_for_turn(db.clone(), "turn-1").unwrap()
    ));
    reads.push(format!(
        "digest {:?}",
        last_event_for_session(db.clone(), "sess-1")
            .unwrap()
            .map(|digest| serde_json::to_string(&digest).unwrap())
    ));
    reads
}

#[tokio::test]
async fn cached_prefix_and_limited_reads_do_not_fetch_archived_prefix_bodies() {
    use cairn_db::storage::history_pack::testing::{seed_fixture_execution, ReadCountingStore};
    let db = cairn_db::storage::migrated_test_db("app-prefix-work").await;
    let events = seed_fixture_execution(&db, "app-prefix-work").await;
    db.execute_script(
        "WITH RECURSIVE seq(n) AS (
                 SELECT 7 UNION ALL SELECT n + 1 FROM seq WHERE n < 1030
             )
             INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type,
                                data, created_at, storage_mode)
             SELECT 'cached-prefix-' || n, 'run-1', 'sess-1', n, 14, 'system:prompt',
                    '{\"eventType\":\"system:prompt\",\"archived\":\"system_prompt\",\"segments\":[{\"hash\":\"0000000000000000000000000000000000000000000000000000000000000000\",\"kind\":\"base\"}]}',
                    14, 'gitcoord' FROM seq"
    ).await.unwrap();
    let path = db.path().to_path_buf();
    let store = db.content_store().unwrap().clone();
    drop(db);
    let db = LocalDb::open(path).await.unwrap();
    let store = Arc::new(ReadCountingStore::new(store));
    assert!(db.set_private_content_store(store.clone()).is_ok());

    let start = read_cost(&db);
    let limited = load_events_limited(&db, "run-1".to_string(), 1, 0)
        .await
        .unwrap();
    assert_eq!(limited.len(), 1);
    assert_eq!(limited[0].id, events.plain);
    assert_read_cost(&db, start, 1, 0, "limited hot slice");
    assert_eq!(
        store.reads(),
        0,
        "a one-row slice does not reconstruct later rows"
    );
    let start = read_cost(&db);
    let suffix = load_events_for_session_after_count(&db, "sess-2".to_string(), 1030)
        .await
        .unwrap();
    assert_eq!(suffix.len(), 2);
    assert_eq!(suffix[0].id, events.second_run);
    assert_read_cost(
        &db,
        start,
        3,
        0,
        "lineage context plus one suffix statement",
    );
    assert_eq!(store.reads(), 0, "cached runs are not reconstructed");
    let start = read_cost(&db);
    assert!(
        load_events_for_session_after_count(&db, "sess-2".to_string(), 1032)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.reads(),
        0,
        "an up-to-date skyline fetches no archived bodies"
    );
    assert_read_cost(
        &db,
        start,
        3,
        0,
        "lineage context plus one empty suffix statement",
    );

    let sessions = vec!["sess-1".to_string(), "sess-2".to_string()];
    let reader = HistoryReader::new(&db);
    for (offset, expected) in [(1030, 2), (1032, 0)] {
        let start = read_cost(&db);
        let suffix = reader
            .hot_sessions_after_count(&sessions, offset)
            .await
            .unwrap();
        let suffix = suffix.expect("all sources remain hot");
        assert_eq!(suffix.rows.len(), expected);
        assert_read_cost(&db, start, 1, 0, "canonical suffix data read");
        assert_eq!(store.reads(), 0, "cached prefix is never reconstructed");
    }

    let _ = load_events_limited(&db, "run-1".to_string(), -1, 0)
        .await
        .unwrap();
    assert!(store.reads() > 0);
}

#[tokio::test]
async fn cached_prefix_hot_selector_keeps_lineage_and_unknown_run_order() {
    let (db, _) = parity_db("app-prefix-order").await;
    db.execute_script(
        "INSERT INTO runs(id, session_id, status, created_at, updated_at)
               VALUES('unknown-a',NULL,'exited',1,1),('unknown-b',NULL,'exited',1,1);
             INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
               VALUES('unknown-newer-session','unknown-a','sess-2',1,1,'assistant:message','{}',1),
                     ('unknown-older-session','unknown-b','sess-1',1,1,'assistant:message','{}',1)"
    ).await.unwrap();
    let expected = load_events_for_session(&db, "sess-2".to_string())
        .await
        .unwrap()
        .0;
    let expected: Vec<String> = expected.into_iter().map(|event| event.id).collect();
    assert_eq!(
        &expected[expected.len() - 2..],
        &[
            "unknown-older-session".to_string(),
            "unknown-newer-session".to_string(),
        ]
    );
    for offset in [-2, 0, 1, 7, 9, 100] {
        let actual = load_events_for_session_after_count(&db, "sess-2".to_string(), offset)
            .await
            .unwrap();
        let actual: Vec<String> = actual.into_iter().map(|event| event.id).collect();
        assert_eq!(
            actual,
            expected
                .iter()
                .skip(offset.max(0) as usize)
                .cloned()
                .collect::<Vec<_>>(),
            "offset {offset} preserves the original stable run/sequence/session-rowid order"
        );
    }
}

#[tokio::test]
async fn limited_reads_keep_sql_limit_and_offset_semantics_for_both_sources() {
    use cairn_db::storage::history_pack::testing::{publish_for_test, read_both};
    let (db, events) = parity_db("app-limit-semantics").await;
    publish_for_test(&db, "exec-1").await;
    for (limit, offset, expected) in [(0, 0, 0), (-1, -2, 6), (-5, 2, 4), (2, -1, 2), (3, 99, 0)] {
        let (hot, pack) = read_both(&db, || async {
            load_events_limited(&db, "run-1".to_string(), limit, offset)
                .await
                .unwrap()
                .into_iter()
                .map(|event| format!("{event:?}"))
                .collect::<Vec<_>>()
        })
        .await;
        assert_eq!(hot, pack, "limit {limit}, offset {offset}");
        assert_eq!(hot.len(), expected, "limit {limit}, offset {offset}");
        if offset <= 0 && limit != 0 {
            assert!(hot[0].contains(&events.plain));
        }
    }
}

#[tokio::test]
async fn job_skyline_seeks_by_ordinal_and_ignores_session_membership() {
    let db = cairn_db::storage::migrated_test_db("job-skyline-edge").await;
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/nonexistent',1,1);
             INSERT INTO jobs(id,project_id,status,created_at,updated_at)
               VALUES('parent','p','complete',1,1),('child','p','complete',2,2);
             INSERT INTO sessions(id,chat_id,backend,status,sequence,created_at,updated_at)
               VALUES('parent-session','parent-chat','claude','closed',1,1,1);
             INSERT INTO sessions(id,chat_id,backend,status,sequence,created_at,updated_at,parent_session_id)
               VALUES('child-session','child-chat','claude','open',1,2,2,'parent-session');
             INSERT INTO runs(id,job_id,session_id,status,created_at,updated_at)
               VALUES('parent-run','parent','parent-session','exited',1,1),
                     ('missing-run','child','missing','exited',30,1),
                     ('null-run','child',NULL,'exited',20,1),
                     ('current-run','child','child-session','exited',10,1);
             INSERT INTO events(id,run_id,sequence,timestamp,event_type,data,created_at)
               VALUES('parent-event','parent-run',0,1,'assistant','{}',1),
                     ('missing-event','missing-run',0,30,'assistant','{}',30),
                     ('null-event','null-run',0,20,'system:error','{}',20),
                     ('later','current-run',2,10,'assistant','{}',10),
                     ('finalized-late','current-run',1,11,'assistant','{}',11);",
    )
    .await
    .unwrap();

    let (full, edge) = list_job_skyline_events(&db, "child", None).await.unwrap();
    let ids: Vec<_> = full.iter().map(|event| event.id.as_str()).collect();
    assert_eq!(
        ids,
        ["missing-event", "null-event", "finalized-late", "later"]
    );
    assert_eq!(edge, Some((3, 2)));

    let (tail, tail_edge) = list_job_skyline_events(&db, "child", Some((3, 1)))
        .await
        .unwrap();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].id, "later");
    assert_eq!(tail_edge, edge);

    let plan = cairn_db::storage::query_plan(
        &db,
        JOB_SKYLINE_RUNS_SQL,
        vec![Value::Text("child".to_string()), Value::Integer(3)],
    )
    .await;
    assert!(
        plan.contains("SEARCH runs USING INDEX idx_runs_job_id"),
        "{plan}"
    );
    assert!(!plan.contains("TEMP B-TREE"), "{plan}");
}

#[tokio::test]
async fn skyline_tail_after_an_edge_reads_only_what_follows_it() {
    use cairn_db::storage::events::history::statements;
    let db = cairn_db::storage::migrated_test_db("skyline-edge").await;
    db.execute_script(
        "INSERT INTO sessions (id, chat_id, backend, status, sequence, created_at, updated_at)
              VALUES ('sky-1', 'sky-chat', 'claude', 'closed', 1, 1, 1);
             INSERT INTO sessions (id, chat_id, backend, status, sequence, created_at, updated_at, parent_session_id)
              VALUES ('sky-2', 'sky-chat', 'claude', 'open', 2, 2, 2, 'sky-1');
             UPDATE sessions SET replaced_by_id = 'sky-2' WHERE id = 'sky-1';
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 6)
             INSERT INTO runs (id, session_id, status, created_at, updated_at)
             SELECT 'sky-run-' || i, CASE WHEN i <= 3 THEN 'sky-1' ELSE 'sky-2' END, 'exited',
                    CASE WHEN i = 6 THEN 50 ELSE 10 * i END, 1
             FROM n;
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i + 1 < 3000)
             INSERT INTO events (id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
             SELECT 'sky-e-' || i, 'sky-run-' || (i / 500 + 1),
                    CASE WHEN i < 1500 THEN 'sky-1' ELSE 'sky-2' END, i % 500, i, 'assistant',
                    '{\"eventType\":\"assistant\",\"content\":\"' || hex(randomblob(512)) || '\",\"isError\":false}', i
             FROM n;",
    )
    .await
    .unwrap();
    let lineage = load_session_lineage_ids(&db, "sky-2").await.unwrap();
    assert_eq!(lineage, ["sky-1", "sky-2"]);
    let full = load_events_for_session_after_count(&db, "sky-2".to_string(), 0)
        .await
        .unwrap();
    assert_eq!(full.len(), 3000);
    let ids = |events: &[Event]| events.iter().map(|e| e.id.clone()).collect::<Vec<_>>();
    let last_edge = edge_after(&db, &lineage, full.last().unwrap())
        .await
        .unwrap();

    for cut in [1usize, 499, 500, 1499, 1500, 2500, 2999, 3000] {
        let edge = edge_after(&db, &lineage, &full[cut - 1])
            .await
            .unwrap()
            .expect("a lineage run's event has an edge");
        let before = db.read_statement_count();
        let tail = load_lineage_events_after_edge(&db, &lineage, edge)
            .await
            .unwrap();
        let statements_read = db.read_statement_count() - before;
        let counted = load_events_for_session_after_count(&db, "sky-2".to_string(), cut as i64)
            .await
            .unwrap();
        assert_eq!(
            ids(&tail.events),
            ids(&counted),
            "cut {cut}: the tail past the edge is the tail past the count"
        );
        assert_eq!(
            tail.edge,
            if cut < full.len() {
                last_edge
            } else {
                Some(edge)
            },
            "cut {cut}"
        );
        let runs_from_edge = 6 - (cut - 1) / 500;
        assert_eq!(statements_read, 1 + runs_from_edge, "cut {cut}");
    }

    let text = |value: &str| Value::Text(value.to_string());
    let runs_plan = cairn_db::storage::query_plan(
        &db,
        &lineage_runs_from_edge_sql("?, ?"),
        vec![
            text("sky-1"),
            text("sky-2"),
            Value::Integer(10),
            Value::Integer(10),
            Value::Integer(1),
        ],
    )
    .await;
    assert!(
        runs_plan.contains("idx_runs_session_id_created_at") && !runs_plan.contains("SCAN"),
        "the runs after an edge are a seek: {runs_plan}"
    );
    let events_plan = cairn_db::storage::query_plan(
        &db,
        &statements::run_after_sequence(),
        vec![text("sky-run-1"), Value::Integer(5)],
    )
    .await;
    assert!(
        events_plan.contains("idx_events_run_sequence")
            && !events_plan.contains("SCAN")
            && !cairn_db::storage::plan_has_sort(&events_plan),
        "a run's events past a sequence are a range seek: {events_plan}"
    );
}

async fn parity_db(
    name: &str,
) -> (
    Arc<LocalDb>,
    cairn_db::storage::history_pack::testing::FixtureEvents,
) {
    use cairn_db::storage::history_pack::testing::seed_fixture_execution;
    let db = Arc::new(cairn_db::storage::migrated_test_db(name).await);
    let events = seed_fixture_execution(&db, name).await;
    (db, events)
}

#[tokio::test]
async fn every_app_read_is_the_same_through_a_pack() {
    use crate::agent_process::stream::TokenCounts;
    use crate::transcripts::stream_store::{finalize_stream, open_stream};
    use cairn_db::storage::history_pack::testing::{evict_all, publish_for_test, read_both};
    let (db, events) = parity_db("app-parity").await;
    db.execute(
        "UPDATE events SET turn_id = 'turn-2' WHERE id = ?1",
        (events.read_result.clone(),),
    )
    .await
    .unwrap();
    let stream = open_stream(
        db.clone(),
        "run-2",
        Some("sess-2"),
        Some("turn-2"),
        "claude",
    )
    .unwrap();
    let reserved = i64::from(stream.stream.sequence);
    insert_row(
        &db,
        "same-second",
        "run-2",
        "sess-2",
        reserved + 1,
        &message("user", "steer"),
    )
    .await;
    insert_row(
        &db,
        "clock-inverted",
        "run-2",
        "sess-2",
        reserved + 2,
        &message("user", "later"),
    )
    .await;
    let created_at = i64::from(stream.stream.created_at);
    db.execute(
        "UPDATE events SET created_at = ?1 WHERE id = 'same-second'",
        (created_at,),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE events SET created_at = ?1 WHERE id = 'clock-inverted'",
        (created_at - 1,),
    )
    .await
    .unwrap();
    db.execute_script(
        "INSERT INTO runs(id,project_id,job_id,status,session_id,created_at,updated_at)
             VALUES ('missing-session','p','job-1','exited','gone',1,1),
                    ('no-session','p','job-1','crashed',NULL,1,1);
             INSERT INTO jobs(id,execution_id,project_id,status,current_session_id,created_at,updated_at)
             VALUES ('child','exec-1','p','complete','fork',3,3);
             INSERT INTO sessions(id,job_id,parent_session_id,status,created_at,updated_at)
             VALUES ('fork','child','sess-2','active',3,3);
             INSERT INTO runs(id,project_id,job_id,status,session_id,created_at,updated_at)
             VALUES ('child-run','p','child','exited','fork',3,3);",
    ).await.unwrap();
    insert_row(
        &db,
        "missing-session-event",
        "missing-session",
        "gone",
        1,
        &message("user", "older session"),
    )
    .await;
    insert_row(
        &db,
        "child-event",
        "child-run",
        "fork",
        1,
        &message("user", "child only"),
    )
    .await;
    let live = page(&db, TranscriptWindow::Tail { limit: 500 }).await;
    assert_eq!(live.streaming.unwrap().id, stream.stream_id());
    let cursor = live.last_rowid.unwrap();
    let finished = finalize_stream(
        db.clone(),
        db.clone(),
        stream.stream_id(),
        stream.version(),
        Some(assistant_event(Some("streamed"), None, None)),
        TokenCounts::default(),
    )
    .unwrap();
    db.execute_script(
        "INSERT INTO events(id,run_id,sequence,timestamp,event_type,data,created_at)
             VALUES ('no-session-error','no-session',1,1,'system:error','{}',1);",
    )
    .await
    .unwrap();
    let delta = page(&db, TranscriptWindow::After { rowid: cursor }).await;
    assert_eq!(
        window_ids(&delta),
        [finished.event_id.as_str(), "no-session-error"]
    );
    assert!(delta.streaming.is_none());
    assert!(page(
        &db,
        TranscriptWindow::After {
            rowid: delta.last_rowid.unwrap()
        }
    )
    .await
    .events
    .is_empty());
    publish_for_test(&db, "exec-1").await;
    let (hot_order, packed_order) = read_both(&db, || async {
        use cairn_db::storage::events::job_history::{load_job_history, HistoryMode};
        let full = load_job_history(&db, "job-1", HistoryMode::Active)
            .await
            .unwrap();
        let ids: Vec<_> = full.into_iter().map(|event| event.id).collect();
        let turn = load_events_for_turn(&db, "turn-2".to_string())
            .await
            .unwrap();
        assert_eq!(turn[0].id, events.read_result);
        assert_eq!(turn[1].id, events.second_run);
        let mut window = page(&db, TranscriptWindow::Tail { limit: 2 }).await;
        let mut pages = Vec::new();
        loop {
            pages.push(
                window
                    .events
                    .into_iter()
                    .map(|event| event.id)
                    .collect::<Vec<_>>(),
            );
            let Some(position) = window.older else { break };
            window = page(&db, TranscriptWindow::Before { position, limit: 2 }).await;
        }
        assert_eq!(ids, pages.into_iter().rev().flatten().collect::<Vec<_>>());
        assert!(ids
            .windows(3)
            .any(|rows| rows == [finished.event_id.as_str(), "same-second", "clock-inverted"]));
        assert_eq!(
            &ids[ids.len() - 2..],
            ["missing-session-event", "no-session-error"]
        );
        assert_eq!(
            locate_job_event(&db, "job-1", "no-session-error")
                .await
                .unwrap(),
            Some(position(4, 1))
        );
        assert!(locate_job_event(&db, "job-1", "child-event")
            .await
            .unwrap()
            .is_none());
        assert!(locate_job_event(&db, "child", "clock-inverted")
            .await
            .unwrap()
            .is_none());
        let child = list_job_transcript_window(&db, "child", TranscriptWindow::Tail { limit: 500 })
            .await
            .unwrap();
        assert_eq!(window_ids(&child), ["child-event"]);
        ids
    })
    .await;
    assert_eq!(hot_order, packed_order);

    let (hot, forced) = read_both(&db, || every_app_read(&db)).await;
    assert_eq!(hot, forced);
    let joined = hot.join("\n");
    assert!(joined.contains("the restored body"));
    assert!(
        joined.contains("bodyWithheld"),
        "the list withholds what it never renders"
    );
    assert!(
        joined.contains("read_segments: Some"),
        "the lean projection attaches segments: {joined}"
    );

    let (hot_detail, forced_detail) = read_both(&db, || async {
        (
            format!(
                "{:?}",
                load_event_by_id(db.clone(), "run-1", &events.read_result).unwrap()
            ),
            locate_job_event(&db, "job-1", &events.second_run)
                .await
                .unwrap(),
            locate_job_event(&db, "job-1", "absent").await.unwrap(),
        )
    })
    .await;
    assert_eq!(hot_detail, forced_detail);
    assert!(hot_detail.0.contains("fn main()"), "{}", hot_detail.0);
    assert_eq!(
        hot_detail.1,
        Some(TranscriptPosition {
            run_seq: 2,
            sequence: 1
        })
    );
    assert_eq!(hot_detail.2, None);

    evict_all(&db).await;
    assert_eq!(hot, every_app_read(&db).await);
    assert!(load_event_by_id(db.clone(), "run-1", &events.read_result)
        .unwrap()
        .is_some());
    assert_eq!(
        locate_job_event(&db, "job-1", &events.second_run)
            .await
            .unwrap(),
        hot_detail.1
    );
}

#[tokio::test]
async fn the_read_token_backfill_writes_nothing_for_a_pack_row() {
    use cairn_db::storage::events::history::HistorySource;
    use cairn_db::storage::history_pack::testing::publish_for_test;
    let (db, _) = parity_db("app-backfill").await;
    db.execute("DELETE FROM event_read_tokens", ())
        .await
        .unwrap();
    publish_for_test(&db, "exec-1").await;
    let cached = "SELECT COUNT(*) FROM event_read_tokens";

    db.set_history_source_override(Some(HistorySource::Pack));
    let _ = list_events(db.clone(), "run-1").unwrap();
    assert_eq!(db.query_opt_i64(cached, ()).await.unwrap(), Some(0));

    db.set_history_source_override(None);
    let _ = list_events(db.clone(), "run-1").unwrap();
    assert_eq!(
        db.query_opt_i64(cached, ()).await.unwrap(),
        Some(1),
        "the hot path still backfills"
    );
}

fn read_cost(db: &LocalDb) -> (usize, usize, usize, usize) {
    (
        db.read_checkout_count(),
        db.read_statement_count(),
        db.statement_count(),
        db.read_transaction_count(),
    )
}

fn assert_read_cost(
    db: &LocalDb,
    start: (usize, usize, usize, usize),
    expected: usize,
    transactions: usize,
    label: &str,
) {
    let end = read_cost(db);
    assert_eq!(
        (
            end.0 - start.0,
            end.1 - start.1,
            end.2 - start.2,
            end.3 - start.3
        ),
        (expected, expected, expected, transactions),
        "{label}: checkouts, read statements, all statements, explicit read transactions"
    );
}

async fn explain(db: &LocalDb, sql: &str, params: Vec<Value>) -> Vec<String> {
    db.query_all(format!("EXPLAIN QUERY PLAN {sql}"), params, |row| {
        row.text(3)
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn transcript_window_statements_stay_on_their_indexes() {
    use cairn_db::storage::events::history::statements;

    let db = cairn_db::storage::migrated_test_db("transcript-window-plans.db").await;
    let text = |value: &str| Value::Text(value.to_string());

    let page_plan = explain(
        &db,
        &statements::run_window(&EventFilter::projecting(list_bodies())),
        vec![
            text("run-1"),
            Value::Integer(i64::MAX),
            Value::Integer(i64::MIN),
            Value::Integer(500),
        ],
    )
    .await;
    assert!(
        page_plan
            .iter()
            .any(|step| step.contains("USING INDEX idx_events_run_sequence")),
        "the page step must seek idx_events_run_sequence, got {page_plan:?}"
    );
    assert!(
        !page_plan
            .iter()
            .any(|step| step.contains("SCAN") || cairn_db::storage::plan_has_sort(step)),
        "the page step must neither scan nor sort, got {page_plan:?}"
    );

    for count in [256, 512] {
        let sessions: Vec<String> = (0..count).map(|n| format!("session-{n}")).collect();
        let (placeholders, binds) = text_in_list(&sessions);
        let lineage_plan = explain(&db, &lineage_run_positions_sql(&placeholders), binds).await;
        assert!(
            lineage_plan
                .iter()
                .any(|step| step.contains("idx_runs_session_id"))
                && !lineage_plan.iter().any(|step| step.contains("SCAN runs")),
            "lineage must seek session membership at {count} binds: {lineage_plan:?}"
        );
    }
    let locate_plan = explain(&db, statements::LOCATE_EVENT, vec![text("event-1")]).await;
    assert!(
        locate_plan
            .iter()
            .any(|step| step.contains("sqlite_autoindex_events_1"))
            && !locate_plan.iter().any(|step| step.contains("SCAN")),
        "locating one event must use its primary key: {locate_plan:?}"
    );
    let delta_plan = explain(
        &db,
        &statements::run_arrivals(&EventFilter::projecting(list_bodies())),
        vec![text("run-1"), Value::Integer(1000)],
    )
    .await;
    assert!(
        delta_plan
            .iter()
            .any(|step| step.contains("idx_events_run_id"))
            && !delta_plan
                .iter()
                .any(|step| step.contains("SCAN") || cairn_db::storage::plan_has_sort(step)),
        "delta must seek its run and rowid cursor: {delta_plan:?}"
    );

    let runs_plan = explain(&db, JOB_RUN_ORDINALS, vec![text("job-1")]).await;
    assert!(
        runs_plan
            .iter()
            .any(|step| step.contains("USING INDEX idx_runs_job_id")),
        "the run list must seek idx_runs_job_id, got {runs_plan:?}"
    );

    let turn_plan = explain(
        &db,
        statements::TURN_START,
        vec![text("turn-1"), text("run-1")],
    )
    .await;
    assert!(
        turn_plan
            .iter()
            .any(|step| step.contains("idx_events_turn_id"))
            && !turn_plan.iter().any(|step| step.contains("SCAN")),
        "the turn snap must seek idx_events_turn_id, got {turn_plan:?}"
    );
}

#[tokio::test]
async fn emitted_run_ordinals_round_trip_across_an_early_insert_and_a_gap() {
    let db = cairn_db::storage::migrated_test_db("run-seq-round-trip").await;
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/nonexistent',1,1);
             INSERT INTO jobs(id,project_id,status,created_at,updated_at) VALUES('j','p','complete',1,1);
             INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
               VALUES('r1','p','j','exited',10,10);
             INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
               VALUES('r2','p','j','exited',20,20);
             INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
               VALUES('r0','p','j','exited',5,5);
             DELETE FROM runs WHERE id = 'r1';",
    )
    .await
    .unwrap();
    let emitted: Vec<(String, i64)> = load_job_run_ordinals(&db, "j")
        .await
        .unwrap()
        .into_iter()
        .map(|run| (run.id, run.ordinal))
        .collect();
    assert_eq!(emitted, vec![("r2".to_string(), 2), ("r0".to_string(), 3)]);
    for (run, ordinal) in emitted {
        let resolved = db
            .read(move |conn| {
                Box::pin(async move {
                    cairn_db::storage::address_lookup::RUN_BY_SEQ
                        .fetch_one(conn, ("j", ordinal))
                        .await?
                        .map(|row| row.text(0))
                        .transpose()
                })
            })
            .await
            .unwrap();
        assert_eq!(resolved.as_deref(), Some(run.as_str()), "chat/{ordinal}");
    }
}

#[test]
fn job_wait_readers_share_the_permission_predicate() {
    let source = include_str!("reconcile.rs");
    let (_, query) = source
        .split_once("SELECT 1 FROM permission_requests pr JOIN runs r ON pr.run_id = r.id")
        .unwrap();
    assert!(query
        .lines()
        .take(45)
        .any(|line| line.contains("pending_permission_card_sql!()")));
}
