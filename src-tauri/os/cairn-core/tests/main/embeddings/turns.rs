use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::{params, Value};
use cairn_embeddings::turns::*;
use cairn_embeddings::{
    embedder::{Corpus, Embed, EmbedFailure, Embedded, Lane, Purpose, VectorKey},
    space::{Reconciled, Trigger},
    vector,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

#[test]
fn a_long_part_is_trimmed_while_short_ones_survive_whole() {
    let parts = vec![
        "short".to_string(),
        "x".repeat(500),
        "also short".to_string(),
    ];
    let fitted = fit_to_budget(parts, 100);
    assert!(fitted.starts_with("short\n\n"));
    assert!(fitted.ends_with("\n\nalso short"));
    assert!(fitted.len() <= 100);
}

#[test]
fn every_part_is_represented_when_all_are_long() {
    let parts = vec!["a".repeat(400), "b".repeat(400), "c".repeat(400)];
    let fitted = fit_to_budget(parts, 90);
    assert!(fitted.contains('a'));
    assert!(fitted.contains('b'));
    assert!(fitted.contains('c'));
    assert!(fitted.len() <= 90);
}

#[test]
fn batches_are_bounded_by_characters_not_only_by_count() {
    let turns: Vec<PendingTurn> = (0..4)
        .map(|index| PendingTurn {
            turn_id: format!("turn-{index}"),
            session_id: "s".to_string(),
            job_id: None,
            project_id: None,
            sequence: index,
        })
        .collect();
    let texts: HashMap<String, String> = turns
        .iter()
        .map(|turn| (turn.turn_id.clone(), "x".repeat(EMBED_BATCH_CHARS / 2 + 1)))
        .collect();

    let batches = batches(&turns, &texts);
    assert_eq!(batches.len(), 4);
}

use cairn_embeddings::embedder::stub::StubEmbed;

#[derive(Debug, Clone)]
struct TurnVector {
    turn_id: String,
    session_id: String,
    job_id: Option<String>,
    sequence: i32,
    embedding: Vec<f32>,
}

async fn load_vectors(
    db: &LocalDb,
    project_id: Option<&str>,
    key: &VectorKey,
) -> DbResult<Vec<TurnVector>> {
    let model = key.model.clone();
    let dims = key.dims.map(i64::from);
    let row_to_vector = |row: &cairn_db::turso::Row| {
        Ok(TurnVector {
            turn_id: row.text(0)?,
            session_id: row.text(1)?,
            job_id: row.opt_text(2)?,
            sequence: row.i64(3)? as i32,
            embedding: vector::from_bytes(&row.blob(4)?),
        })
    };
    const COLUMNS: &str = "SELECT turn_id, session_id, job_id, sequence, embedding
                             FROM turn_embeddings
                            WHERE dims > 0 AND model = ?1 AND (?2 IS NULL OR dims = ?2)";
    match project_id {
        Some(project_id) => {
            db.query_all(
                format!("{COLUMNS} AND project_id = ?3"),
                params![model, dims, project_id.to_string()],
                row_to_vector,
            )
            .await
        }
        None => {
            db.query_all(COLUMNS, params![model, dims], row_to_vector)
                .await
        }
    }
}

async fn loaded(db: &LocalDb, embedder: &dyn Embed) -> SemanticSearch {
    let search = SemanticSearch::new();
    search
        .refresh(db, embedder.active(Corpus::Turns), 0, false)
        .await
        .expect("the turn vectors load");
    search
}

async fn migrated_db() -> LocalDb {
    cairn_core_base::storage::migrated_test_db("cairn-turn-embeddings-turso.db").await
}

fn tokenless_client() -> StubEmbed {
    StubEmbed::unconfigured()
}

fn tokened_client() -> StubEmbed {
    StubEmbed::cohere()
}

fn cohere_any() -> VectorKey {
    VectorKey {
        model: "cohere-embed-v4".to_string(),
        dims: None,
    }
}

const ALL: Scope = Scope::History { floor: None };

async fn load_pending_turns(
    db: &LocalDb,
    scope: Scope,
    key: &VectorKey,
    limit: usize,
) -> DbResult<Vec<PendingTurn>> {
    match scope {
        Scope::Deferred { since, after } => Ok(load_deferred_turns(db, since, after, limit)
            .await?
            .into_iter()
            .map(|row| row.turn)
            .collect()),
        Scope::Live { floor } => {
            Ok(
                plan_walk(db, key, Direction::Forward, floor, limit, unix_now())
                    .await?
                    .pending,
            )
        }
        Scope::History { floor } => {
            Ok(
                plan_walk(db, key, Direction::Backward, floor, limit, unix_now())
                    .await?
                    .pending,
            )
        }
    }
}

async fn pending(db: &LocalDb, scope: Scope, limit: usize) -> DbResult<Vec<PendingTurn>> {
    load_pending_turns(db, scope, &cohere_any(), limit).await
}

async fn pass(db: &LocalDb, embedder: &dyn Embed, scope: Scope) -> SweepSummary {
    embed_pending(db, embedder, scope, SWEEP_LIMIT)
        .await
        .unwrap()
        .expect("embedding is configured")
}

async fn seed_project(db: &LocalDb) {
    db.execute_script(
        "
        INSERT INTO workspaces(id, name, created_at, updated_at)
         VALUES ('workspace-1', 'Workspace', 1, 1);
        INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
         VALUES ('project-1', 'workspace-1', 'Project', 'proj', '/tmp/project', 1, 1);
        ",
    )
    .await
    .unwrap();
}

async fn seed_turn(
    db: &LocalDb,
    turn_id: &str,
    state: &str,
    created_at: i64,
    events: &[(&str, &str)],
) {
    seed_turn_row(db, turn_id, None, state, created_at, events).await;
}

async fn seed_turn_at(db: &LocalDb, turn_id: &str, rowid: i64, created_at: i64) {
    let events = [("assistant", "prose")];
    seed_turn_row(db, turn_id, Some(rowid), "complete", created_at, &events).await;
}

async fn seed_turn_row(
    db: &LocalDb,
    turn_id: &str,
    rowid: Option<i64>,
    state: &str,
    created_at: i64,
    events: &[(&str, &str)],
) {
    let run_id = format!("run-{turn_id}");
    let session_id = format!("session-{turn_id}");
    db.execute(
        "INSERT INTO runs(id, project_id, status, session_id, created_at, updated_at)
         VALUES (?1, 'project-1', 'live', ?2, ?3, ?3)",
        params![run_id.as_str(), session_id.as_str(), created_at],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO turns(rowid, id, session_id, run_id, sequence, state, created_at,
                           updated_at)
         VALUES (?6, ?1, ?2, ?3, 1, ?4, ?5, ?5)",
        params![
            turn_id,
            session_id.as_str(),
            run_id.as_str(),
            state,
            created_at,
            rowid
        ],
    )
    .await
    .unwrap();
    for (index, (event_type, content)) in events.iter().enumerate() {
        db.execute(
            "INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp,
                                event_type, data, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?6)",
            params![
                format!("{turn_id}-event-{index}"),
                run_id.as_str(),
                session_id.as_str(),
                turn_id,
                index as i64,
                created_at,
                *event_type,
                serde_json::json!({ "content": content }).to_string()
            ],
        )
        .await
        .unwrap();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn pending_turns_are_ended_ones_without_a_vector_newest_first() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(&db, "turn-old", "complete", 100, &[("assistant", "a")]).await;
    seed_turn(&db, "turn-new", "complete", 300, &[("assistant", "b")]).await;
    seed_turn(&db, "turn-live", "running", 400, &[("assistant", "c")]).await;
    seed_turn(&db, "turn-done", "complete", 200, &[("assistant", "d")]).await;
    upsert_turn_vector(
        &db,
        &PendingTurn {
            turn_id: "turn-done".to_string(),
            session_id: "session-turn-done".to_string(),
            job_id: None,
            project_id: Some("project-1".to_string()),
            sequence: 1,
        },
        &vector::to_bytes(&[0.5, 0.5]),
        "cohere-embed-v4",
        2,
    )
    .await
    .unwrap();

    let pending = pending(&db, ALL, 10).await.unwrap();
    let ids: Vec<&str> = pending.iter().map(|turn| turn.turn_id.as_str()).collect();
    assert_eq!(ids, vec!["turn-new", "turn-old"]);
    assert_eq!(pending[0].project_id.as_deref(), Some("project-1"));
}

#[tokio::test(flavor = "current_thread")]
async fn a_tombstoned_turn_is_never_reconsidered() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(
        &db,
        "turn-tools",
        "complete",
        100,
        &[("tool_result", "12345 rows")],
    )
    .await;

    assert_eq!(pending_count(&db, &cohere_any()).await.unwrap(), 1);
    let summary = embed_pending(&db, &tokened_client(), ALL, 10)
        .await
        .unwrap()
        .expect("a turn with no text needs no gateway call");
    assert_eq!(summary.tombstoned, 1);
    assert_eq!(summary.embedded, 0);
    assert_eq!(pending_count(&db, &cohere_any()).await.unwrap(), 0);

    assert!(load_vectors(&db, Some("project-1"), &cohere_any())
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn without_an_account_nothing_is_written_and_the_turn_stays_pending() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(
        &db,
        "turn-prose",
        "complete",
        100,
        &[("assistant", "scheduling fairness")],
    )
    .await;

    assert_eq!(
        embed_pending(&db, &tokenless_client(), ALL, 10)
            .await
            .unwrap(),
        None
    );
    assert_eq!(pending_count(&db, &cohere_any()).await.unwrap(), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn a_boundary_that_cannot_be_read_is_never_established() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(&db, "turn-1", "complete", 100, &[("assistant", "a")]).await;
    db.execute_batch("DROP TABLE embedding_state")
        .await
        .unwrap();

    assert_eq!(install_boundary(&db).await, None);
}

#[tokio::test(flavor = "current_thread")]
async fn a_fresh_install_with_no_turns_legitimately_has_a_zero_boundary() {
    let db = migrated_db().await;
    assert_eq!(install_boundary(&db).await, Some(0));
}

#[tokio::test(flavor = "current_thread")]
async fn deferred_retries_respect_the_consent_boundary() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(&db, "turn-old", "complete", 100, &[("assistant", "a")]).await;
    seed_turn(&db, "turn-new", "complete", 500, &[("assistant", "b")]).await;
    for turn_id in ["turn-old", "turn-new"] {
        upsert_turn_vector(
            &db,
            &PendingTurn {
                turn_id: turn_id.to_string(),
                session_id: format!("session-{turn_id}"),
                job_id: None,
                project_id: Some("project-1".to_string()),
                sequence: 1,
            },
            &[],
            "cohere-embed-v4",
            DEFERRED_DIMS,
        )
        .await
        .unwrap();
    }

    let floored = pending(
        &db,
        Scope::Deferred {
            since: Some(300),
            after: None,
        },
        10,
    )
    .await
    .unwrap();
    assert_eq!(
        floored
            .iter()
            .map(|t| t.turn_id.as_str())
            .collect::<Vec<_>>(),
        vec!["turn-new"]
    );

    let unfloored = pending(&db, retry_from(None), 10).await.unwrap();
    assert_eq!(unfloored.len(), 2);
}

#[tokio::test(flavor = "current_thread")]
async fn the_install_boundary_is_written_once_and_never_moves() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(&db, "turn-before", "complete", 100, &[("assistant", "a")]).await;

    assert_eq!(install_boundary(&db).await, Some(100));

    seed_turn(&db, "turn-after", "complete", 500, &[("assistant", "b")]).await;
    assert_eq!(install_boundary(&db).await, Some(100));
}

#[tokio::test(flavor = "current_thread")]
async fn an_unreadable_turn_is_never_tombstoned() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(&db, "turn-archived", "complete", 100, &[("assistant", "")]).await;
    db.execute(
        "UPDATE events SET storage_mode = 'zstd' WHERE turn_id = 'turn-archived'",
        (),
    )
    .await
    .unwrap();

    let summary = embed_pending(&db, &tokened_client(), ALL, 10)
        .await
        .unwrap()
        .expect("the pass itself succeeds");
    assert_eq!(summary.deferred, 1);
    assert_eq!(summary.tombstoned, 0);

    let retryable = pending(&db, retry_from(None), 10).await.unwrap();
    assert_eq!(retryable.len(), 1);
    assert_eq!(retryable[0].turn_id, "turn-archived");
    assert!(load_vectors(&db, None, &cohere_any())
        .await
        .unwrap()
        .is_empty());
}

async fn archive_as_zstd(db: &LocalDb, event_id: &str, original: &str) {
    let blob = cairn_core_base::storage::compress(original.as_bytes()).unwrap();
    db.execute(
        "UPDATE events SET storage_mode = 'zstd', codec = 'zstd_v1', data_blob = ?1,
                           data = '{\"archived\":\"zstd\"}'
          WHERE id = ?2",
        params![Value::Blob(blob), event_id],
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn an_archived_turn_that_restores_without_prose_is_settled_not_deferred() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(&db, "turn-tools", "complete", 100, &[("assistant", "")]).await;
    archive_as_zstd(
        &db,
        "turn-tools-event-0",
        r#"{"eventType":"assistant","toolUses":[{"id":"t1","name":"mcp__cairn__read","input":{"paths":["file:a.rs"]}}]}"#,
    )
    .await;

    let summary = embed_pending(&db, &tokened_client(), ALL, 10)
        .await
        .unwrap()
        .expect("the pass itself succeeds");
    assert_eq!(summary.tombstoned, 1);
    assert_eq!(summary.deferred, 0);
    let retryable = pending(&db, retry_from(None), 10).await.unwrap();
    assert!(retryable.is_empty(), "nothing left to retry");
}

#[tokio::test(flavor = "current_thread")]
async fn archived_prose_is_restored_into_the_turn_text() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(&db, "turn-prose", "complete", 100, &[("assistant", "")]).await;
    archive_as_zstd(
        &db,
        "turn-prose-event-0",
        r#"{"eventType":"assistant","content":"the cache key now carries the filter"}"#,
    )
    .await;

    let turn = PendingTurn {
        turn_id: "turn-prose".to_string(),
        session_id: "session-turn-prose".to_string(),
        job_id: None,
        project_id: Some("project-1".to_string()),
        sequence: 1,
    };
    let prose = load_turn_texts(&db, &[turn]).await.unwrap();
    let found = &prose["turn-prose"];
    assert_eq!(found.text, "the cache key now carries the filter");
    assert!(!found.uncertain);
}

#[tokio::test(flavor = "current_thread")]
async fn a_deferred_turn_does_not_block_the_sweep_from_reaching_older_ones() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(
        &db,
        "turn-older",
        "complete",
        100,
        &[("tool_result", "bulk")],
    )
    .await;
    seed_unreadable(&db, "turn-unreadable", 300).await;

    let first = embed_pending(&db, &tokened_client(), ALL, 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.deferred, 1);

    let second = embed_pending(&db, &tokened_client(), ALL, 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.tombstoned, 1, "the sweep reached the older turn");
    assert_eq!(second.deferred, 0);
}

#[tokio::test(flavor = "current_thread")]
async fn a_turn_still_running_when_the_walk_passes_it_is_embedded_once_it_ends() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(
        &db,
        "turn-long",
        "running",
        unix_now() - 7200,
        &[("assistant", "substance")],
    )
    .await;
    seed_turn(
        &db,
        "turn-short",
        "complete",
        unix_now() - 3600,
        &[("assistant", "brief")],
    )
    .await;
    let embedder = tokened_client();
    let floor = Some(0);

    let walked = pass(&db, &embedder, Scope::History { floor }).await;
    assert_eq!(walked.embedded, 1);
    assert!(!walked.remaining, "the history walk is done");
    let waiting = pass(&db, &embedder, Scope::Live { floor }).await;
    assert_eq!((waiting.embedded, waiting.examined), (0, 1));

    db.execute(
        "UPDATE turns SET state = 'complete' WHERE id = 'turn-long'",
        (),
    )
    .await
    .unwrap();
    let ended = pass(&db, &embedder, Scope::Live { floor }).await;
    assert_eq!(ended.embedded, 1);
    assert_eq!(pending_count(&db, &cohere_any()).await.unwrap(), 0);
    let idle = pass(&db, &embedder, Scope::Live { floor }).await;
    assert_eq!(idle.examined, 0, "settled, it leaves the open set");
}

async fn archived_fixture(name: &str) -> LocalDb {
    use cairn_db::storage::history_pack::testing::{
        archive_for_test, publish_for_test, resolve_fixture_issue, seed_fixture_execution,
        seed_hot_tail,
    };
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    seed_fixture_execution(&db, name).await;
    resolve_fixture_issue(&db, 1).await;
    publish_for_test(&db, "exec-1").await;
    archive_for_test(&db).await;
    assert_eq!(
        hot_events(&db).await,
        0,
        "the fixture's events left the table"
    );
    seed_hot_tail(&db, name).await;
    db
}

async fn hot_events(db: &LocalDb) -> i64 {
    db.query_one("SELECT COUNT(*) FROM events", (), |row| row.i64(0))
        .await
        .unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn archived_turns_are_neither_embedded_nor_tombstoned_nor_pending() {
    let db = archived_fixture("turn-embeddings-archived.db").await;
    let key = cohere_any();
    assert_eq!(pending_count(&db, &key).await.unwrap(), 2);

    let walked = pass(&db, &tokened_client(), ALL).await;
    assert_eq!(
        (walked.embedded, walked.tombstoned, walked.deferred),
        (2, 0, 0)
    );
    let rows: HashMap<String, (String, i64)> = db
        .query_all(
            "SELECT turn_id, model, dims FROM turn_embeddings",
            (),
            |row| Ok((row.text(0)?, (row.text(1)?, row.i64(2)?))),
        )
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(rows.get("turn-1"), Some(&("m".to_string(), 1)));
    assert!(!rows.contains_key("turn-2"), "{rows:?}");
    assert!(rows.contains_key("turn-3") && rows.contains_key("turn-runless"));
    assert_eq!(pending_count(&db, &key).await.unwrap(), 0);
    let progress = turn_progress(&db, &key, None).await.unwrap();
    assert_eq!(
        (progress.embedded, progress.eligible),
        (2, 2),
        "archived turns the sweep will never settle do not hold the corpus short"
    );

    let marked = PendingTurn {
        turn_id: "turn-2".to_string(),
        session_id: "sess-2".to_string(),
        job_id: Some("job-1".to_string()),
        project_id: Some("p".to_string()),
        sequence: 1,
    };
    upsert_turn_vector(&db, &marked, &[], "cohere-embed-v4", DEFERRED_DIMS)
        .await
        .unwrap();
    let retried = pass(
        &db,
        &tokened_client(),
        Scope::Deferred {
            since: None,
            after: None,
        },
    )
    .await;
    assert_eq!(
        (retried.examined, retried.tombstoned, retried.embedded),
        (1, 0, 0)
    );
    assert_eq!(retried.last_turn.as_deref(), Some("turn-2"));
    let dims = db
        .query_one(
            "SELECT dims FROM turn_embeddings WHERE turn_id = 'turn-2'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(dims, i64::from(DEFERRED_DIMS));
}

#[tokio::test(flavor = "current_thread")]
async fn an_archived_turn_keeps_its_excerpt() {
    use cairn_db::storage::history_pack::testing::{
        archive_for_test, publish_for_test, resolve_fixture_issue, seed_fixture_execution,
    };
    let db = cairn_core_base::storage::migrated_test_db("turn-excerpts-archived.db").await;
    seed_fixture_execution(&db, "excerpt").await;
    resolve_fixture_issue(&db, 1).await;
    publish_for_test(&db, "exec-1").await;
    let turns = vec!["turn-1".to_string(), "turn-2".to_string()];
    let hot = turn_excerpts(&db, &turns, 150).await;
    assert_eq!(hot.len(), 2, "{hot:?}");

    archive_for_test(&db).await;
    assert_eq!(hot_events(&db).await, 0);
    assert_eq!(turn_excerpts(&db, &turns, 150).await, hot);
}

#[tokio::test(flavor = "current_thread")]
async fn a_turns_excerpt_is_its_longest_content_event() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(
        &db,
        "turn-1",
        "complete",
        100,
        &[
            ("user", "ok"),
            (
                "assistant",
                "the substantial answer that carries the subject",
            ),
            ("tool_result", &"noise".repeat(100)),
        ],
    )
    .await;

    let excerpts = turn_excerpts(&db, &["turn-1".to_string()], 150).await;
    let excerpt = excerpts.get("turn-1").expect("turn has content");
    assert_eq!(excerpt.event_type, "assistant");
    assert_eq!(
        excerpt.text,
        "the substantial answer that carries the subject"
    );
    assert!(!excerpt.text.contains("noise"));
}

#[tokio::test(flavor = "current_thread")]
async fn stored_vectors_round_trip_through_the_project_scan() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(&db, "turn-1", "complete", 100, &[("assistant", "a")]).await;
    upsert_turn_vector(
        &db,
        &PendingTurn {
            turn_id: "turn-1".to_string(),
            session_id: "session-turn-1".to_string(),
            job_id: Some("job-1".to_string()),
            project_id: Some("project-1".to_string()),
            sequence: 7,
        },
        &vector::to_bytes(&[0.25, -0.5, 1.0]),
        "cohere-embed-v4",
        3,
    )
    .await
    .unwrap();

    let scoped = load_vectors(&db, Some("project-1"), &cohere_any())
        .await
        .unwrap();
    assert_eq!(scoped.len(), 1);
    assert_eq!(scoped[0].embedding, vec![0.25, -0.5, 1.0]);
    assert_eq!(scoped[0].sequence, 7);
    assert_eq!(scoped[0].session_id, "session-turn-1");
    assert_eq!(scoped[0].job_id.as_deref(), Some("job-1"));

    assert!(load_vectors(&db, Some("other-project"), &cohere_any())
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        load_vectors(&db, None, &cohere_any()).await.unwrap().len(),
        1
    );
}

fn retry_from(after: Option<&str>) -> Scope {
    Scope::Deferred {
        since: None,
        after: after.map(str::to_string),
    }
}

async fn seed_unreadable(db: &LocalDb, turn_id: &str, created_at: i64) {
    seed_turn(db, turn_id, "complete", created_at, &[("assistant", "")]).await;
    db.execute(
        "UPDATE events SET storage_mode = 'zstd' WHERE turn_id = ?1",
        params![turn_id],
    )
    .await
    .unwrap();
}

async fn count_rows(db: &LocalDb, sql: &str) -> i64 {
    db.query_one(sql, (), |row| row.i64(0)).await.unwrap()
}

async fn seed_vector(db: &LocalDb, turn_id: &str, model: &str, embedding: &[f32]) {
    upsert_turn_vector(
        db,
        &PendingTurn {
            turn_id: turn_id.to_string(),
            session_id: format!("session-{turn_id}"),
            job_id: None,
            project_id: Some("project-1".to_string()),
            sequence: 1,
        },
        &vector::to_bytes(embedding),
        model,
        embedding.len() as i32,
    )
    .await
    .unwrap();
}

async fn plan(db: &LocalDb, sql: &str, values: Vec<Value>) -> String {
    db.query_all(format!("EXPLAIN QUERY PLAN {sql}"), values, |row| {
        row.text(3)
    })
    .await
    .unwrap()
    .join("\n")
}

#[tokio::test(flavor = "current_thread")]
async fn excerpts_for_a_full_page_of_turns_seek_the_turn_index() {
    let db = migrated_db().await;
    let turns = 100;
    let values: Vec<Value> = (0..turns)
        .map(|index| Value::Text(format!("turn-{index}")))
        .chain(
            CONTENT_EVENT_TYPES
                .iter()
                .map(|kind| Value::Text((*kind).to_string())),
        )
        .collect();
    let excerpts = plan(&db, &turn_events_sql(turns), values).await;
    assert!(
        excerpts.contains("idx_events_turn_id") && !excerpts.contains("idx_events_type_run"),
        "{excerpts}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_walk_step_seeks_by_rowid_and_probes_only_the_space_index() {
    let db = migrated_db().await;
    for filter in [FORWARD, BACKWARD] {
        let mut values = space_params(&cohere_any());
        values.extend([Value::Integer(10), Value::Integer(WALK_WINDOW as i64)]);
        let walk = plan(&db, &walk_sql(&db, filter), values).await;
        assert!(
            walk.contains("INTEGER PRIMARY KEY") && walk.contains("idx_turn_embeddings_space"),
            "{walk}"
        );
    }
    let deferred = plan(
        &db,
        &deferred_sql(&db),
        vec![
            Value::Integer(0),
            Value::Text(String::new()),
            Value::Integer(64),
        ],
    )
    .await;
    assert!(
        deferred.contains("idx_turn_embeddings_deferred"),
        "{deferred}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_stray_vector_of_another_model_is_neither_read_nor_settled() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(&db, "turn-new", "complete", 300, &[("assistant", "b")]).await;
    seed_turn(&db, "turn-stray", "complete", 200, &[("assistant", "a")]).await;
    seed_vector(&db, "turn-new", "m2", &[1.0, 0.0, 0.0]).await;
    seed_vector(&db, "turn-stray", "m1", &[1.0, 0.0, 0.0]).await;
    let m2 = VectorKey {
        model: "m2".into(),
        dims: Some(3),
    };

    let read: Vec<String> = load_vectors(&db, None, &m2)
        .await
        .unwrap()
        .into_iter()
        .map(|turn| turn.turn_id)
        .collect();
    assert_eq!(read, ["turn-new"]);
    assert_eq!(
        load_pending_turns(&db, ALL, &m2, 10)
            .await
            .unwrap()
            .into_iter()
            .map(|turn| turn.turn_id)
            .collect::<Vec<_>>(),
        ["turn-stray"],
        "the stray's turn is embedded again in m2"
    );
    assert_eq!(pending_count(&db, &m2).await.unwrap(), 1);

    let embedder = StubEmbed::new("m2", 3);
    let ranked = loaded(&db, &embedder)
        .await
        .rank_turns(
            &db,
            &embedder,
            None,
            "anything",
            Some(5),
            far_deadline(),
            &mut LaneTiming::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        ranked.into_iter().map(|t| t.turn_id).collect::<Vec<_>>(),
        ["turn-new"]
    );
    let m1 = StubEmbed::new("m1", 3);
    let ranked = loaded(&db, &m1)
        .await
        .rank_turns(
            &db,
            &m1,
            None,
            "anything",
            Some(5),
            far_deadline(),
            &mut LaneTiming::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        ranked.into_iter().map(|t| t.turn_id).collect::<Vec<_>>(),
        ["turn-stray"]
    );
}

fn far_deadline() -> std::time::Instant {
    std::time::Instant::now() + Duration::from_secs(60)
}

#[tokio::test(flavor = "current_thread")]
async fn a_ranking_records_its_phases_and_why_it_declined() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(&db, "turn-a", "complete", 100, &[("assistant", "a")]).await;
    seed_vector(&db, "turn-a", "m2", &[1.0, 0.0, 0.0]).await;
    let search = SemanticSearch::new();
    let embedder = StubEmbed::new("m2", 3);
    async fn rank(
        db: &LocalDb,
        search: &SemanticSearch,
        embedder: &StubEmbed,
        query: &str,
        timing: &mut LaneTiming,
    ) -> Result<Vec<ScoredTurn>, Decline> {
        search
            .rank_turns(db, embedder, None, query, Some(5), far_deadline(), timing)
            .await
    }

    let mut cold = LaneTiming::default();
    assert_eq!(
        rank(&db, &search, &embedder, "anything", &mut cold).await,
        Err(Decline::Warming)
    );
    assert!(cold.cold);
    assert_eq!(cold.decline, Some(Decline::Warming));
    assert_eq!(cold.embed_started, None, "nothing was sent");

    search
        .refresh(&db, embedder.active(Corpus::Turns), 0, false)
        .await
        .unwrap();
    let mut warm = LaneTiming::default();
    assert!(rank(&db, &search, &embedder, "anything", &mut warm)
        .await
        .is_ok());
    assert!(!warm.cold);
    assert!(warm.embed_started.is_some());
    assert!(warm.embed_ms.is_some());
    assert!(warm.vector_load_ms.is_some());
    assert!(warm.scan_ms.is_some());
    assert_eq!(warm.decline, None);

    let sent = embedder.calls().len();
    let mut again = LaneTiming::default();
    assert!(rank(&db, &search, &embedder, "anything", &mut again)
        .await
        .is_ok());
    assert_eq!(embedder.calls().len(), sent);
    assert_eq!(again.embed_started, None);

    embedder.set_paused(true);
    let mut paused = LaneTiming::default();
    assert!(matches!(
        rank(&db, &search, &embedder, "anything else", &mut paused).await,
        Err(Decline::Paused { .. })
    ));
    assert_eq!(paused.scan_ms, None);
    embedder.set_paused(false);

    let sent = embedder.calls().len();
    let mut empty = LaneTiming::default();
    assert_eq!(
        search
            .rank_turns(
                &db,
                &embedder,
                Some("no-such-project"),
                "a third",
                Some(5),
                far_deadline(),
                &mut empty
            )
            .await,
        Err(Decline::NoVectors)
    );
    assert_eq!(embedder.calls().len(), sent, "nothing was sent");

    let mut unconfigured = LaneTiming::default();
    assert_eq!(
        rank(
            &db,
            &search,
            &StubEmbed::unconfigured(),
            "anything",
            &mut unconfigured
        )
        .await,
        Err(Decline::Unconfigured)
    );
}

#[tokio::test(flavor = "current_thread")]
async fn the_index_follows_the_table_and_a_reload_never_blocks_a_query() {
    let db = migrated_db().await;
    seed_project(&db).await;
    for (turn, created) in [("turn-a", 100), ("turn-b", 200)] {
        seed_turn(&db, turn, "complete", created, &[("assistant", turn)]).await;
    }
    seed_vector(&db, "turn-a", "m2", &[1.0, 0.0, 0.0]).await;
    let embedder = StubEmbed::new("m2", 3);
    let space = embedder.active(Corpus::Turns);
    let search = loaded(&db, &embedder).await;
    let held = |search: &SemanticSearch| search.snapshot().map(|index| index.len());
    assert_eq!(held(&search), Some(1));

    seed_vector(&db, "turn-b", "m2", &[0.0, 1.0, 0.0]).await;
    search.refresh(&db, space.clone(), 0, false).await.unwrap();
    assert_eq!(held(&search), Some(2), "new rows are appended");

    db.execute("DELETE FROM turn_embeddings WHERE turn_id = 'turn-a'", ())
        .await
        .unwrap();
    search.refresh(&db, space.clone(), 0, false).await.unwrap();
    assert_eq!(
        held(&search),
        Some(2),
        "only a membership check sees a row leave"
    );
    search.refresh(&db, space.clone(), 0, true).await.unwrap();
    assert_eq!(held(&search), Some(1), "the evicted row is dropped");
    assert!(!search
        .snapshot()
        .unwrap()
        .rowids()
        .contains(&rowid_of_vector(&db, "turn-a").await.unwrap_or(-1)));

    let guard = search.refreshing.lock().await;
    let ranked = search
        .rank_turns(
            &db,
            &embedder,
            None,
            "anything",
            Some(5),
            far_deadline(),
            &mut LaneTiming::default(),
        )
        .await;
    assert_eq!(
        ranked
            .unwrap()
            .into_iter()
            .map(|turn| turn.turn_id)
            .collect::<Vec<_>>(),
        ["turn-b"]
    );
    drop(guard);

    let before = Arc::downgrade(&search.snapshot().unwrap());
    search.refresh(&db, space, 1, false).await.unwrap();
    let after = search.snapshot().unwrap();
    assert_eq!(after.generation(), 1, "a new generation reloads whole");
    assert!(before.upgrade().is_none(), "the old copy is let go first");
}

#[tokio::test(flavor = "current_thread")]
async fn a_full_index_keeps_the_newest_turns_whatever_order_they_were_stored_in() {
    let db = migrated_db().await;
    seed_project(&db).await;
    let stored = 2300;
    seed_bulk(&db, "old", stored, 100, false).await;
    db.execute(
        "INSERT INTO turn_embeddings(turn_id, session_id, project_id, sequence, embedding,
                                     model, dims, created_at, updated_at)
         SELECT id, session_id, 'project-1', 1, X'0000803F0000000000000000', 'm2', 3, 1, 1
           FROM turns ORDER BY created_at DESC",
        (),
    )
    .await
    .unwrap();
    let embedder = StubEmbed::new("m2", 3);
    let space = embedder.active(Corpus::Turns);
    let search = SemanticSearch::with_budget(5 * 1024 * 48);
    let created = |search: &SemanticSearch| {
        let held: Vec<String> = search
            .snapshot()
            .unwrap()
            .rowids()
            .iter()
            .map(i64::to_string)
            .collect();
        let sql = format!(
            "SELECT COUNT(*), MIN(t.created_at), MAX(t.created_at) FROM turn_embeddings te
               JOIN turns t ON t.id = te.turn_id WHERE te.rowid IN ({})",
            held.join(", ")
        );
        let db = &db;
        async move {
            db.query_one(sql, (), |row| Ok((row.i64(0)?, row.i64(1)?, row.i64(2)?)))
                .await
                .unwrap()
        }
    };
    let keep = 1920;
    let newest = 100 + stored as i64 - 1;

    search.refresh(&db, space.clone(), 0, false).await.unwrap();
    assert_eq!(created(&search).await, (keep, newest - keep + 1, newest));

    let before = search.snapshot().unwrap();
    search.refresh(&db, space.clone(), 0, true).await.unwrap();
    assert!(
        Arc::ptr_eq(&before, &search.snapshot().unwrap()),
        "the turns left out are not loaded again"
    );
    drop(before);

    seed_bulk(&db, "new", 200, 10_000, false).await;
    db.execute(
        "INSERT INTO turn_embeddings(turn_id, session_id, project_id, sequence, embedding,
                                     model, dims, created_at, updated_at)
         SELECT id, session_id, 'project-1', 1, X'0000803F0000000000000000', 'm2', 3, 1, 1
           FROM turns WHERE created_at >= 10000",
        (),
    )
    .await
    .unwrap();
    search.refresh(&db, space.clone(), 0, false).await.unwrap();
    assert_eq!(
        created(&search).await,
        (keep, newest - (keep - 200) + 1, 10_199),
        "passing the budget drops the oldest without waiting for a membership check"
    );
    assert!(search.snapshot().unwrap().resident_bytes() <= 2 * 1024 * 48);

    let store = |filter: &str| {
        db.execute(
            format!(
                "INSERT INTO turn_embeddings(turn_id, session_id, project_id, sequence, embedding,
                                             model, dims, created_at, updated_at)
                 SELECT id, session_id, 'project-1', 1, X'0000803F0000000000000000', 'm2', 3, 1, 1
                   FROM turns WHERE {filter}"
            ),
            (),
        )
    };
    let trimmed = created(&search).await;
    seed_bulk(&db, "late", 1, 50, false).await;
    store("id = 'late-0'").await.unwrap();
    seed_bulk(&db, "fresh", 1, 20_000, false).await;
    store("id = 'fresh-0'").await.unwrap();
    search.refresh(&db, space.clone(), 0, false).await.unwrap();
    assert_eq!(
        created(&search).await,
        (trimmed.0 + 1, trimmed.1, 20_000),
        "with room to spare, an old turn embedded late still gives way to the newer ones left out"
    );

    seed_bulk(&db, "backlog", 5000, 30_000, false).await;
    store("id LIKE 'backlog-%'").await.unwrap();
    search.refresh(&db, space, 0, false).await.unwrap();
    assert_eq!(
        created(&search).await,
        (keep, 35_000 - keep, 34_999),
        "a backlog wider than the budget is chosen from before it is loaded"
    );
    assert!(search.snapshot().unwrap().resident_bytes() <= 2 * 1024 * 48);
}

#[tokio::test(flavor = "current_thread")]
async fn choosing_which_turns_to_hold_never_reads_a_vector() {
    use cairn_embeddings::turn_index::{NEWEST_ROWIDS, STORED_ROWIDS};

    let db = migrated_db().await;
    for (sql, limit) in [(STORED_ROWIDS, None), (NEWEST_ROWIDS, Some(10))] {
        let mut values = space_params(&cohere_any());
        values.extend(limit.map(Value::Integer));
        let plan = plan(&db, sql, values).await;
        assert!(
            plan.contains("COVERING INDEX idx_turn_embeddings_space"),
            "{plan}"
        );
        assert!(!plan.contains("TEMP B-TREE"), "{plan}");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_turn_deleted_after_the_index_loaded_is_not_returned() {
    let db = migrated_db().await;
    seed_project(&db).await;
    for turn in ["turn-a", "turn-b"] {
        seed_turn(&db, turn, "complete", 100, &[("assistant", turn)]).await;
        seed_vector(&db, turn, "m2", &[1.0, 1.0, 1.0]).await;
    }
    let embedder = StubEmbed::new("m2", 3);
    let search = loaded(&db, &embedder).await;
    db.execute("DELETE FROM turn_embeddings WHERE turn_id = 'turn-a'", ())
        .await
        .unwrap();
    let ranked = search
        .rank_turns(
            &db,
            &embedder,
            None,
            "anything",
            Some(5),
            far_deadline(),
            &mut LaneTiming::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        ranked
            .into_iter()
            .map(|turn| turn.turn_id)
            .collect::<Vec<_>>(),
        ["turn-b"]
    );
}

struct SlowEmbed(StubEmbed, Duration);

#[async_trait::async_trait]
impl Embed for SlowEmbed {
    async fn embed(
        &self,
        lane: Lane,
        corpus: Corpus,
        purpose: Purpose,
        texts: Vec<String>,
    ) -> Result<Embedded, EmbedFailure> {
        tokio::time::sleep(self.1).await;
        self.0.embed(lane, corpus, purpose, texts).await
    }
    fn active(&self, corpus: Corpus) -> Option<VectorKey> {
        self.0.active(corpus)
    }
    fn space(&self) -> Option<cairn_embeddings::embedder::EmbedSpace> {
        self.0.space()
    }
    fn ready(&self) -> bool {
        self.0.ready()
    }
    fn health(&self) -> cairn_embeddings::embedder::EmbedHealth {
        self.0.health()
    }
    fn reset_health(&self) {
        self.0.reset_health()
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_slow_embed_returns_the_text_lane_within_the_deadline() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(&db, "turn-a", "complete", 100, &[("assistant", "a")]).await;
    seed_vector(&db, "turn-a", "m2", &[1.0, 0.0, 0.0]).await;
    let slow = SlowEmbed(StubEmbed::new("m2", 3), Duration::from_secs(5));
    let search = loaded(&db, &slow).await;
    let started = std::time::Instant::now();
    let mut timing = LaneTiming::default();
    let ranked = search
        .rank_turns(
            &db,
            &slow,
            None,
            "anything",
            Some(5),
            started + Duration::from_millis(100),
            &mut timing,
        )
        .await;
    assert_eq!(
        ranked,
        Err(Decline::Slow {
            bound: SEMANTIC_DEADLINE
        })
    );
    assert!(
        started.elapsed() < Duration::from_millis(600),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(timing.decline.map(Decline::as_str), Some("slow"));
    assert!(timing.embed_ms.is_some_and(|ms| ms >= 100));
}

async fn rowid_of_vector(db: &LocalDb, turn_id: &str) -> Option<i64> {
    db.query_one(
        "SELECT rowid FROM turn_embeddings WHERE turn_id = ?1",
        params![turn_id],
        |row| row.i64(0),
    )
    .await
    .ok()
}

#[tokio::test(flavor = "current_thread")]
async fn a_refused_turn_is_deferred_and_the_turns_batched_with_it_are_embedded() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(&db, "turn-a", "complete", 100, &[("assistant", "a")]).await;
    seed_turn(&db, "turn-poison", "complete", 200, &[("assistant", "x")]).await;
    seed_turn(&db, "turn-c", "complete", 300, &[("assistant", "c")]).await;
    let embedder = tokened_client();
    let refused = || Some(EmbedFailure::Rejected("too long".into()));
    embedder.script(vec![refused(), None, refused(), None]);
    let summary = embed_pending(&db, &embedder, ALL, 10)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((summary.embedded, summary.deferred), (2, 1));
    let calls = embedder.calls();
    assert_eq!(
        calls
            .iter()
            .map(|call| call.texts.len())
            .collect::<Vec<_>>(),
        [3, 1, 1, 1]
    );
    assert_eq!(
        count_rows(
            &db,
            "SELECT COUNT(*) FROM turn_embeddings WHERE turn_id = 'turn-poison' AND dims = -1"
        )
        .await,
        1
    );
    assert_eq!(pending_count(&db, &cohere_any()).await.unwrap(), 0);
    assert!(embedder.ready(), "a refusal pauses nobody else");

    embedder.script(vec![refused()]);
    let retry = embed_pending(
        &db,
        &embedder,
        Scope::Deferred {
            since: None,
            after: None,
        },
        10,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!((retry.deferred, retry.embedded), (1, 0));
}

#[tokio::test(flavor = "current_thread")]
async fn progress_counts_the_active_space_within_the_consent_scope() {
    let db = migrated_db().await;
    seed_project(&db).await;
    for (turn, at) in [("t-old", 100), ("t-a", 300), ("t-b", 400), ("t-c", 500)] {
        seed_turn(&db, turn, "complete", at, &[("assistant", "prose")]).await;
    }
    seed_turn(&db, "t-tools", "complete", 600, &[("tool_result", "x")]).await;
    seed_turn(&db, "t-live", "running", 700, &[("assistant", "y")]).await;
    seed_unreadable(&db, "t-unread", 800).await;
    let embedder = tokened_client();
    let key = embedder.active(Corpus::Turns).unwrap();

    let before = turn_progress(&db, &key, None).await.unwrap();
    assert_eq!((before.embedded, before.eligible), (0, 6));

    embed_pending(&db, &embedder, ALL, 2).await.unwrap();
    let after_one = turn_progress(&db, &key, None).await.unwrap();
    assert_eq!(
        (after_one.embedded, after_one.eligible, after_one.deferred),
        (0, 4, 1)
    );
    embed_pending(&db, &embedder, ALL, 2).await.unwrap();
    let after_two = turn_progress(&db, &key, None).await.unwrap();
    assert_eq!((after_two.embedded, after_two.eligible), (2, 4));
    embed_pending(&db, &embedder, ALL, 10).await.unwrap();
    let done = turn_progress(&db, &key, None).await.unwrap();
    assert_eq!((done.embedded, done.eligible, done.deferred), (4, 4, 1));

    let scoped = turn_progress(&db, &key, Some(300)).await.unwrap();
    assert_eq!((scoped.embedded, scoped.eligible), (3, 3));
    let other = VectorKey {
        model: "m2".into(),
        dims: Some(1536),
    };
    assert_eq!(turn_progress(&db, &other, None).await.unwrap().embedded, 0);
}

#[tokio::test(flavor = "current_thread")]
async fn a_paused_gate_sends_nothing_and_writes_nothing() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(&db, "turn-a", "complete", 100, &[("assistant", "a")]).await;
    seed_turn(&db, "turn-b", "complete", 200, &[("assistant", "b")]).await;
    let embedder = tokened_client();
    embedder.set_paused(true);

    let error = embed_pending(&db, &embedder, ALL, 10).await.unwrap_err();
    assert!(
        matches!(error, SweepError::Embedding(EmbedFailure::Paused { .. })),
        "{error:?}"
    );
    assert!(embedder.calls().is_empty());
    assert_eq!(pending_count(&db, &cohere_any()).await.unwrap(), 2);
    assert_eq!(
        count_rows(&db, "SELECT COUNT(*) FROM turn_embeddings").await,
        0
    );
}

#[tokio::test(flavor = "current_thread")]
async fn turns_wait_while_the_selected_model_is_down_and_embed_with_it_when_it_returns() {
    const MODEL: &str = "nvidia/Nemotron-3-Embed-8B-BF16";
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(&db, "turn-a", "complete", 100, &[("assistant", "a")]).await;
    seed_turn(&db, "turn-b", "complete", 200, &[("assistant", "b")]).await;
    let embedder = StubEmbed::new(MODEL, 8);
    let key = VectorKey {
        model: MODEL.to_string(),
        dims: Some(8),
    };

    embedder.set_unresolved();
    let outcome = embed_pending(&db, &embedder, ALL, SWEEP_LIMIT).await;
    assert!(matches!(outcome, Ok(None)), "{outcome:?}");
    embedder.set_space("cairn", MODEL, 8);
    embedder.script(vec![Some(EmbedFailure::Failed(format!(
        "{MODEL} did not load"
    )))]);
    let outcome = embed_pending(&db, &embedder, ALL, SWEEP_LIMIT).await;
    assert!(
        matches!(outcome, Err(SweepError::Embedding(EmbedFailure::Failed(_)))),
        "{outcome:?}"
    );
    assert_eq!(
        count_rows(&db, "SELECT COUNT(*) FROM turn_embeddings").await,
        0,
        "no vector, tombstone or deferral: the turns are untouched"
    );
    assert_eq!(pending_count(&db, &key).await.unwrap(), 2);

    let summary = embed_pending(&db, &embedder, Scope::Live { floor: None }, SWEEP_LIMIT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(summary.embedded, 2);
    assert_eq!(pending_count(&db, &key).await.unwrap(), 0);
    assert_eq!(
        count_rows(
            &db,
            "SELECT COUNT(*) FROM turn_embeddings
              WHERE model != 'nvidia/Nemotron-3-Embed-8B-BF16' OR dims != 8"
        )
        .await,
        0
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_failed_call_keeps_the_calls_before_it_and_leaves_the_rest_pending() {
    let db = migrated_db().await;
    seed_project(&db).await;
    for index in 0..(2 * EMBED_BATCH as i64 + 1) {
        seed_turn(
            &db,
            &format!("turn-{index:02}"),
            "complete",
            100 + index,
            &[("assistant", "prose")],
        )
        .await;
    }
    let embedder = tokened_client();
    embedder.script(vec![None, Some(EmbedFailure::Failed("HTTP 500".into()))]);

    let error = embed_pending(&db, &embedder, ALL, SWEEP_LIMIT)
        .await
        .unwrap_err();
    assert_eq!(
        error,
        SweepError::Embedding(EmbedFailure::Failed("HTTP 500".into()))
    );
    let calls = embedder.calls();
    assert_eq!(calls.len(), 2, "nothing is sent after the failure");
    assert_eq!(calls[0].texts.len(), EMBED_BATCH);
    assert_eq!(
        (calls[0].corpus, calls[0].purpose),
        (Corpus::Turns, Purpose::Document)
    );
    assert_eq!(
        count_rows(
            &db,
            "SELECT COUNT(*) FROM turn_embeddings
              WHERE model = 'cohere-embed-v4' AND dims = 1536"
        )
        .await,
        EMBED_BATCH as i64,
        "the first call's vectors are kept, labelled with what made them"
    );
    assert_eq!(
        pending_count(&db, &cohere_any()).await.unwrap(),
        EMBED_BATCH as i64 + 1
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_retry_that_still_cannot_read_a_turn_writes_nothing() {
    let db = migrated_db().await;
    seed_project(&db).await;
    for (index, turn_id) in ["turn-a", "turn-b", "turn-c"].into_iter().enumerate() {
        seed_unreadable(&db, turn_id, 100 + index as i64).await;
    }
    let embedder = tokened_client();
    let first = embed_pending(&db, &embedder, ALL, 10)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.deferred, 3);
    db.execute("UPDATE turn_embeddings SET updated_at = 5", ())
        .await
        .unwrap();
    let rows = || async {
        db.query_all(
            "SELECT turn_id, dims, model, created_at, updated_at
               FROM turn_embeddings ORDER BY turn_id",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.i64(1)?,
                    row.text(2)?,
                    row.i64(3)?,
                    row.i64(4)?,
                ))
            },
        )
        .await
        .unwrap()
    };
    let before = rows().await;

    for _ in 0..2 {
        let retry = embed_pending(&db, &embedder, retry_from(None), 10)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (retry.deferred, retry.embedded, retry.tombstoned),
            (3, 0, 0)
        );
    }
    assert_eq!(rows().await, before, "two retries wrote nothing");
    assert!(embedder.calls().is_empty());

    db.execute(
        "UPDATE events SET storage_mode = NULL, data = '{\"content\":\"recovered\"}'
          WHERE turn_id = 'turn-b'",
        (),
    )
    .await
    .unwrap();
    let retry = embed_pending(&db, &embedder, retry_from(None), 10)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((retry.deferred, retry.embedded), (2, 1));
    assert_eq!(
        count_rows(
            &db,
            "SELECT COUNT(*) FROM turn_embeddings WHERE turn_id = 'turn-b' AND dims = 1536"
        )
        .await,
        1
    );
}

#[tokio::test(flavor = "current_thread")]
async fn the_deferred_walk_visits_every_marker_and_wraps() {
    let db = migrated_db().await;
    seed_project(&db).await;
    let ids: Vec<String> = (0..5).map(|index| format!("turn-d{index}")).collect();
    for (index, turn_id) in ids.iter().enumerate() {
        seed_unreadable(&db, turn_id, 100 + index as i64).await;
    }
    let embedder = tokened_client();
    embed_pending(&db, &embedder, ALL, 10)
        .await
        .unwrap()
        .unwrap();

    let mut after: Option<String> = None;
    let mut pages: Vec<Vec<String>> = Vec::new();
    for _ in 0..4 {
        let scope = retry_from(after.as_deref());
        let page = pending(&db, scope.clone(), 2).await.unwrap();
        pages.push(page.into_iter().map(|turn| turn.turn_id).collect());
        let summary = embed_pending(&db, &embedder, scope, 2)
            .await
            .unwrap()
            .unwrap();
        after = summary.remaining.then_some(summary.last_turn).flatten();
    }
    assert_eq!(
        pages,
        [
            vec![ids[0].clone(), ids[1].clone()],
            vec![ids[2].clone(), ids[3].clone()],
            vec![ids[4].clone()],
            vec![ids[0].clone(), ids[1].clone()],
        ]
    );
}

async fn seed_bulk(db: &LocalDb, prefix: &str, count: usize, created_at: i64, settled: bool) {
    let ids: Vec<usize> = (0..count).collect();
    for chunk in ids.chunks(500) {
        let turns = chunk
            .iter()
            .map(|index| {
                let at = created_at + *index as i64;
                format!("('{prefix}-{index}', 's-{prefix}-{index}', 1, 'complete', {at}, {at})")
            })
            .collect::<Vec<_>>()
            .join(", ");
        let mut sql = format!(
            "INSERT INTO turns(id, session_id, sequence, state, created_at, updated_at)
             VALUES {turns};"
        );
        if settled {
            let rows = chunk
                .iter()
                .map(|index| {
                    format!("('{prefix}-{index}', 's-{prefix}-{index}', 1, X'', 'cohere-embed-v4', 0, 1, 1)")
                })
                .collect::<Vec<_>>()
                .join(", ");
            sql.push_str(&format!(
                "INSERT INTO turn_embeddings(turn_id, session_id, sequence, embedding, model,
                                             dims, created_at, updated_at)
                 VALUES {rows};"
            ));
        }
        db.execute_script(sql).await.unwrap();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_pass_reads_a_bounded_window_whatever_the_size_of_history() {
    let db = migrated_db().await;
    seed_project(&db).await;
    let embedder = tokened_client();
    let floor = Some(1000);
    let (held, history) = (300, 3 * WALK_WINDOW + 100);
    seed_bulk(&db, "held", held, 100, false).await;
    seed_bulk(&db, "done", history, 1000, true).await;

    let mut passes = 0;
    loop {
        let summary = pass(&db, &embedder, Scope::History { floor }).await;
        assert!(summary.examined <= WALK_WINDOW, "{summary:?}");
        assert_eq!(summary.embedded + summary.tombstoned + summary.deferred, 0);
        passes += 1;
        if !summary.remaining {
            break;
        }
    }
    assert_eq!(passes, (held + history).div_ceil(WALK_WINDOW));

    for _ in 0..3 {
        for scope in [Scope::Live { floor }, Scope::History { floor }] {
            let summary = pass(&db, &embedder, scope.clone()).await;
            assert_eq!(
                (summary.examined, summary.remaining),
                (0, false),
                "{scope:?}"
            );
        }
    }
    assert_eq!(
        pending_count(&db, &cohere_any()).await.unwrap(),
        held as i64
    );

    let at = unix_now() - 3600;
    for (index, turn) in ["new-a", "new-b", "new-c"].into_iter().enumerate() {
        let created_at = at + index as i64;
        seed_turn(&db, turn, "complete", created_at, &[("assistant", "prose")]).await;
    }
    seed_turn(
        &db,
        "new-live",
        "running",
        at + 3,
        &[("assistant", "prose")],
    )
    .await;
    let arrived = pass(&db, &embedder, Scope::Live { floor }).await;
    assert_eq!((arrived.examined, arrived.embedded), (4, 3));
    let open = pass(&db, &embedder, Scope::Live { floor }).await;
    assert_eq!((open.examined, open.embedded), (1, 0), "only the open turn");
}

#[tokio::test(flavor = "current_thread")]
async fn a_model_switch_restarts_the_walk() {
    use cairn_embeddings::space::keeper;

    let db = std::sync::Arc::new(migrated_db().await);
    seed_project(&db).await;
    seed_turn(&db, "turn-a", "complete", 100, &[("assistant", "a")]).await;
    seed_turn(&db, "turn-b", "complete", 200, &[("assistant", "b")]).await;
    let stub = std::sync::Arc::new(StubEmbed::new("m1", 4));
    let (keeper, _worker) = keeper(db.clone(), stub.clone());
    keeper.reconcile(Trigger::Startup).await.unwrap();

    assert_eq!(pass(&db, stub.as_ref(), ALL).await.embedded, 2);
    assert_eq!(pass(&db, stub.as_ref(), ALL).await.examined, 0, "walked");
    let before_switch = load_walk(&db).await.unwrap();

    stub.set_space("cairn", "m2", 4);
    assert_eq!(
        keeper.reconcile(Trigger::Sweep).await.unwrap(),
        Reconciled::Switched
    );
    commit_walk(&db, before_switch.epoch, &before_switch)
        .await
        .unwrap();
    assert_eq!(load_walk(&db).await.unwrap().head, None);

    assert_eq!(pass(&db, stub.as_ref(), ALL).await.embedded, 2);
    assert_eq!(
        count_rows(
            &db,
            "SELECT COUNT(*) FROM turn_embeddings WHERE model = 'm2'"
        )
        .await,
        2
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_paused_backfill_holds_history_embeds_new_turns_and_resumes_where_it_stopped() {
    use cairn_embeddings::space::keeper as new_keeper;

    let db = std::sync::Arc::new(migrated_db().await);
    seed_project(&db).await;
    let history = SWEEP_LIMIT + 6;
    for index in 0..history {
        let turn = format!("turn-{index:03}");
        let text = format!("history {index}");
        seed_turn(
            &db,
            &turn,
            "complete",
            100 + index as i64,
            &[("assistant", &text)],
        )
        .await;
    }
    let stub = std::sync::Arc::new(StubEmbed::new("m1", 4));
    let (keeper, worker) = new_keeper(db.clone(), stub.clone());
    let keeper = std::sync::Arc::new(keeper);
    keeper.reconcile(Trigger::Startup).await.unwrap();
    let mut sweep = TurnSweep::new(keeper.clone());
    let embedded = || count_rows(&db, "SELECT COUNT(*) FROM turn_embeddings WHERE dims > 0");

    sweep.step(true).await;
    assert_eq!(embedded().await, SWEEP_LIMIT as i64);
    assert!(stub
        .calls()
        .iter()
        .all(|call| call.lane == Lane::Background));
    let stopped_at = load_walk(&db).await.unwrap().tail;

    keeper.set_backfill_paused(true).await.unwrap();
    drop(sweep);
    drop(keeper);
    drop(worker);

    let (keeper, _worker) = new_keeper(db.clone(), stub.clone());
    let keeper = std::sync::Arc::new(keeper);
    keeper.reconcile(Trigger::Startup).await.unwrap();
    assert!(keeper.backfill_paused().await.unwrap());
    assert_eq!(load_walk(&db).await.unwrap().tail, stopped_at);
    let mut sweep = TurnSweep::new(keeper.clone());
    let before = stub.calls().len();
    seed_turn(
        &db,
        "turn-new",
        "complete",
        unix_now() - 120,
        &[("assistant", "fresh turn")],
    )
    .await;
    sweep.step(true).await;
    let paused: Vec<_> = stub.calls().split_off(before);
    assert_eq!(paused.len(), 1, "only the turn that just ended: {paused:?}");
    assert_eq!(paused[0].lane, Lane::Interactive);
    assert!(paused[0].texts[0].contains("fresh turn"));
    assert_eq!(
        load_walk(&db).await.unwrap().tail,
        stopped_at,
        "history held"
    );
    let ranked = loaded(&db, stub.as_ref())
        .await
        .rank_turns(
            &db,
            stub.as_ref(),
            None,
            "what happened",
            Some(3),
            far_deadline(),
            &mut LaneTiming::default(),
        )
        .await;
    assert!(ranked.is_ok_and(|turns| !turns.is_empty()));
    let query = stub.calls().pop().unwrap();
    assert_eq!(
        (query.lane, query.purpose),
        (Lane::Interactive, Purpose::Query)
    );

    keeper.set_backfill_paused(false).await.unwrap();
    let before = stub.calls().len();
    sweep.step(true).await;
    let resumed: Vec<String> = stub
        .calls()
        .split_off(before)
        .into_iter()
        .flat_map(|call| call.texts)
        .collect();
    assert_eq!(
        resumed.len(),
        6,
        "only the history not yet reached: {resumed:?}"
    );
    assert!(resumed.iter().all(|text| text.contains("history ")));
    assert_eq!(embedded().await, history as i64 + 1);
    let space = VectorKey {
        model: "m1".into(),
        dims: Some(4),
    };
    assert_eq!(pending_count(&db, &space).await.unwrap(), 0);
}

async fn rowid_of(db: &LocalDb, turn_id: &str) -> i64 {
    db.query_one(
        "SELECT rowid FROM turns WHERE id = ?1",
        params![turn_id],
        |row| row.i64(0),
    )
    .await
    .unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn a_turn_that_becomes_visible_below_a_newer_one_is_still_reached() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(&db, "turn-old", "complete", 100, &[("assistant", "a")]).await;
    let embedder = tokened_client();
    assert_eq!(pass(&db, &embedder, ALL).await.embedded, 1);
    let head = load_walk(&db).await.unwrap().head.unwrap();

    let now = unix_now();
    seed_turn_at(&db, "turn-second", head + 2, now).await;
    let between = pass(&db, &embedder, Scope::Live { floor: None }).await;
    assert_eq!(between.embedded, 1);
    assert_eq!(
        load_walk(&db).await.unwrap().head,
        Some(head),
        "the head stops short of a young turn"
    );

    seed_turn_at(&db, "turn-first", head + 1, now).await;
    let after = pass(&db, &embedder, Scope::Live { floor: None }).await;
    assert_eq!((after.embedded, after.examined), (1, 2));
    assert_eq!(pending_count(&db, &cohere_any()).await.unwrap(), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn a_rowid_reused_below_the_head_is_still_reached() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(&db, "turn-a", "complete", 100, &[("assistant", "a")]).await;
    seed_turn(&db, "turn-b", "complete", 200, &[("assistant", "b")]).await;
    let embedder = tokened_client();
    assert_eq!(pass(&db, &embedder, ALL).await.embedded, 2);
    let reused = rowid_of(&db, "turn-b").await;

    db.execute_script(
        "DELETE FROM events WHERE turn_id = 'turn-b';
         DELETE FROM turn_embeddings WHERE turn_id = 'turn-b';
         DELETE FROM turns WHERE id = 'turn-b';",
    )
    .await
    .unwrap();
    pass(&db, &embedder, Scope::Live { floor: None }).await;
    assert_eq!(
        load_walk(&db).await.unwrap().head,
        Some(rowid_of(&db, "turn-a").await)
    );
    seed_turn_at(&db, "turn-c", reused, 300).await;
    let reached = pass(&db, &embedder, Scope::Live { floor: None }).await;
    assert_eq!(reached.embedded, 1);
}

#[tokio::test(flavor = "current_thread")]
async fn the_open_set_lets_go_of_orphans_and_of_turns_consent_no_longer_covers() {
    let db = migrated_db().await;
    seed_project(&db).await;
    let now = unix_now();
    seed_turn(&db, "turn-orphan", "running", 100, &[("assistant", "a")]).await;
    seed_turn(
        &db,
        "turn-live",
        "running",
        now - 600,
        &[("assistant", "b")],
    )
    .await;
    let embedder = tokened_client();

    pass(&db, &embedder, ALL).await;
    assert_eq!(load_walk(&db).await.unwrap().open, vec!["turn-live"]);
    let held = pass(&db, &embedder, Scope::Live { floor: None }).await;
    assert_eq!(held.examined, 1);

    let floor = Some(now);
    pass(&db, &embedder, Scope::Live { floor }).await;
    assert!(load_walk(&db).await.unwrap().open.is_empty());
    let idle = pass(&db, &embedder, Scope::Live { floor }).await;
    assert_eq!(idle.examined, 0);
}

#[tokio::test(flavor = "current_thread")]
async fn the_open_set_rotates_so_none_waits_behind_turns_that_never_settle() {
    let db = migrated_db().await;
    seed_project(&db).await;
    let embedder = tokened_client();
    let count = OPEN_REVISIT + 44;
    seed_bulk(&db, "open", count, unix_now() - 3600, false).await;
    db.execute("UPDATE turns SET state = 'running'", ())
        .await
        .unwrap();
    pass(&db, &embedder, ALL).await;
    assert_eq!(load_walk(&db).await.unwrap().open.len(), count);
    pass(&db, &embedder, Scope::Live { floor: None }).await;

    db.execute("UPDATE turns SET state = 'complete'", ())
        .await
        .unwrap();
    pass(&db, &embedder, Scope::Live { floor: None }).await;
    assert_eq!(
        count_rows(
            &db,
            "SELECT COUNT(*) FROM turn_embeddings WHERE turn_id = 'open-0'"
        )
        .await,
        1,
        "the turns past the first revisit come next"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn gaining_consent_walks_the_history_it_passed_over() {
    let db = migrated_db().await;
    seed_project(&db).await;
    seed_turn(&db, "turn-old", "complete", 100, &[("assistant", "a")]).await;
    seed_turn(&db, "turn-new", "complete", 500, &[("assistant", "b")]).await;
    let embedder = tokened_client();

    let without = pass(&db, &embedder, Scope::History { floor: Some(300) }).await;
    assert_eq!((without.embedded, without.remaining), (1, false));

    let with = pass(&db, &embedder, ALL).await;
    assert_eq!(with.embedded, 1, "the pre-boundary turn is reached");
    assert_eq!(pending_count(&db, &cohere_any()).await.unwrap(), 0);
}
