use std::collections::HashMap;
use std::sync::Arc;

use super::*;
use crate::models::{SearchContentType, SearchFilters};
use crate::storage::history_pack::testing::{
    archive_for_test, publish_for_test, resolve_fixture_issue, seed_fixture_execution,
    FixtureEvents,
};
use crate::storage::search_index::documents::MetaChange;
use crate::storage::search_index::event_documents::visit_event_documents;
use crate::storage::search_index::outbox::DRAIN_BATCH;
use crate::storage::{DbResult, LocalDb, RowExt};

struct Fixture {
    _dirs: (tempfile::TempDir, tempfile::TempDir),
    db: LocalDb,
    index: SearchIndex,
    events: FixtureEvents,
}

async fn packed(name: &str) -> Fixture {
    let db_dir = tempfile::tempdir().unwrap();
    let index_dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(db_dir.path().join("search.db"))
        .await
        .unwrap();
    let events = seed_fixture_execution(&db, name).await;
    resolve_fixture_issue(&db, 1).await;
    publish_for_test(&db, "exec-1").await;
    let index = SearchIndex::open_or_create(index_dir.path()).unwrap();
    index.rebuild(&db).await.unwrap();
    Fixture {
        _dirs: (db_dir, index_dir),
        db,
        index,
        events,
    }
}

fn found(index: &SearchIndex) -> Vec<Vec<String>> {
    ["task", "restored", "second"]
        .into_iter()
        .map(|query| {
            let filters = SearchFilters {
                content_types: Some(vec!["event".to_string()]),
                ..Default::default()
            };
            let mut ids: Vec<String> = index
                .search(query, Some(filters))
                .unwrap()
                .into_iter()
                .map(|hit| hit.id)
                .collect();
            ids.sort();
            ids
        })
        .collect()
}

async fn hot_events(db: &LocalDb) -> i64 {
    db.query_one("SELECT COUNT(*) FROM events", (), |row| row.i64(0))
        .await
        .unwrap()
}

#[tokio::test]
async fn event_pages_emit_packed_override_after_eviction_during_visit() {
    let fixture = packed("search-handoff").await;
    let db = &fixture.db;
    let event_id = &fixture.events.plain;
    let mut seen = Vec::new();
    visit_event_documents(db, true, |page, is_packed| {
        let contains_event = page.iter().any(|doc| &doc.source_id == event_id);
        if contains_event {
            seen.push(is_packed);
        }
        Box::pin(async move {
            if contains_event && !is_packed {
                archive_for_test(db).await;
            }
            Ok(())
        })
    })
    .await
    .unwrap();
    assert_eq!(seen, [false, true]);
    assert_eq!(hot_events(db).await, 0);
}

#[tokio::test]
async fn authored_projection_survives_packing_and_ledger_withdrawal() {
    use crate::operator_deliveries::{AnnotationCommentRange, OperatorSource};

    let db_dir = tempfile::tempdir().unwrap();
    let index_dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(db_dir.path().join("search.db"))
        .await
        .unwrap();
    let events = seed_fixture_execution(&db, "authored-packed").await;
    let quote = "> amphibian outsidevoice\n\n";
    let comment = "amphibian été";
    let source = OperatorSource {
        text: "froglight".into(),
        generated: format!("{quote}{comment}"),
        attachment_uris: Vec::new(),
        comment_ranges: Some(vec![AnnotationCommentRange {
            start: quote.len(),
            end: quote.len() + comment.len(),
        }]),
    };
    let content = source.compose();
    let data = serde_json::json!({ "eventType": "user", "content": content });
    db.execute(
        "UPDATE events SET event_type = 'user', data = ?2 WHERE id = ?1",
        (events.plain.clone(), data.to_string()),
    )
    .await
    .unwrap();
    let index = SearchIndex::open_or_create(index_dir.path()).unwrap();
    index.rebuild(&db).await.unwrap();
    let authored = SearchFilters {
        authored: Some(cairn_common::contract::AuthoredSearch::Operator),
        ..Default::default()
    };
    let expected = std::slice::from_ref(&events.plain);
    let ordinary_ids = || {
        index
            .search("outsidevoice", None)
            .unwrap()
            .into_iter()
            .map(|hit| hit.id)
            .collect::<Vec<_>>()
    };
    assert_eq!(ordinary_ids().as_slice(), expected);
    assert!(index
        .search("amphibian", Some(authored.clone()))
        .unwrap()
        .is_empty());

    db.execute(
        "INSERT INTO operator_deliveries
                 (id, job_id, source_payload, author_provenance, event_id, item_ordinal,
                  run_id, session_id, turn_id, delivery_order, created_at)
                 SELECT 'authored-ledger', r.job_id, ?2, ?3, e.id, 0,
                        e.run_id, e.session_id, e.turn_id, 1, e.created_at
                   FROM events e JOIN runs r ON r.id = e.run_id WHERE e.id = ?1",
        (
            events.plain.clone(),
            serde_json::to_string(&source).unwrap(),
            r#"{"kind":"operator","principal":{"kind":"machine","device_id":"fixture"}}"#,
        ),
    )
    .await
    .unwrap();
    index.apply_pending(&db).await.unwrap();
    let verify_authored = || {
        let hits = index.search("amphibian", Some(authored.clone())).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].id, events.plain);
        let excerpt = &hits[0].snippet;
        assert!(excerpt.text.contains("amphibian été"), "{excerpt:?}");
        assert_eq!(
            excerpt
                .highlights
                .iter()
                .map(|range| &excerpt.text[range.clone()])
                .collect::<Vec<_>>(),
            ["amphibian"]
        );
        assert!(!excerpt.text.contains("outsidevoice"));
        assert!(index
            .search("outsidevoice", Some(authored.clone()))
            .unwrap()
            .is_empty());
    };
    verify_authored();

    resolve_fixture_issue(&db, 1).await;
    publish_for_test(&db, "exec-1").await;
    archive_for_test(&db).await;
    assert_eq!(hot_events(&db).await, 0);
    index.rebuild(&db).await.unwrap();
    verify_authored();
    assert_eq!(ordinary_ids().as_slice(), expected);

    db.execute(
        "DELETE FROM operator_deliveries WHERE id = 'authored-ledger'",
        (),
    )
    .await
    .unwrap();
    index.apply_pending(&db).await.unwrap();
    assert!(index
        .search("amphibian", Some(authored.clone()))
        .unwrap()
        .is_empty());
    assert_eq!(ordinary_ids().as_slice(), expected);
}

#[tokio::test]
async fn an_upsert_for_an_archived_event_keeps_its_document() {
    let fixture = packed("search-upsert").await;
    let before = found(&fixture.index);
    assert_eq!(before[0], vec![fixture.events.plain.clone()]);

    archive_for_test(&fixture.db).await;
    assert_eq!(hot_events(&fixture.db).await, 0);
    fixture
        .db
        .execute(
            "INSERT INTO search_outbox(id, source_table, source_id, content_type, op,
                                               status, created_at)
                     VALUES ('late-upsert', 'events', ?1, 'event', 'upsert', 'pending', 1)",
            (fixture.events.plain.clone(),),
        )
        .await
        .unwrap();
    assert!(fixture.index.apply_pending(&fixture.db).await.unwrap() >= 1);

    assert_eq!(found(&fixture.index), before);
}

#[tokio::test]
async fn renumbering_a_job_reaches_hot_and_archived_events_of_every_session() {
    let fixture = packed("search-renumber").await;
    fixture
        .db
        .execute_script(
            "UPDATE runs SET issue_id = 'issue-1';
                     UPDATE jobs SET uri_segment = 'builder' WHERE id = 'job-1';
                     UPDATE executions SET seq = 1 WHERE id = 'exec-1';",
        )
        .await
        .unwrap();
    let key = |id: &str| source_key(&SearchContentType::Event, id);
    let keys = [key(&fixture.events.plain), key(&fixture.events.second_run)];
    for archived in [false, true] {
        if archived {
            archive_for_test(&fixture.db).await;
            assert_eq!(hot_events(&fixture.db).await, 0);
        }
        fixture.index.rebuild(&fixture.db).await.unwrap();
        let metadata = fixture.index.metadata_db().await.unwrap();
        metadata
            .execute(
                "UPDATE search_documents SET turn = NULL, uri_tail = '/1/1/builder/chat'
                          WHERE key = ?1",
                (keys[1].clone(),),
            )
            .await
            .unwrap();
        fixture
            .db
            .execute(
                "INSERT INTO search_outbox(id, source_table, source_id, content_type, op,
                                                   status, created_at)
                         VALUES (lower(hex(randomblob(16))), 'job_turns', 'job-1', 'event',
                                 'resync', 'pending', 1)",
                (),
            )
            .await
            .unwrap();
        fixture.index.apply_pending(&fixture.db).await.unwrap();
        let rows = fixture.index.document_metadata(&keys).await.unwrap();
        let numbered: Vec<_> = keys
            .iter()
            .map(|key| (rows[key].turn, rows[key].uri_tail.as_str()))
            .collect();
        assert_eq!(
            numbered,
            [
                (Some(1), "/1/1/builder/chat/turn/1"),
                (Some(2), "/1/1/builder/chat/turn/2"),
            ],
            "archived: {archived}"
        );
    }
}

#[tokio::test]
async fn a_rebuild_indexes_archived_events_from_their_packs() {
    let fixture = packed("search-rebuild").await;
    let before = found(&fixture.index);
    assert_eq!(
        before,
        vec![
            vec![fixture.events.plain.clone()],
            vec![fixture.events.restored.clone()],
            vec![fixture.events.second_run.clone()],
        ]
    );

    fixture
        .db
        .execute_script("UPDATE history_tier SET evicted_at = 5")
        .await
        .unwrap();
    fixture.db.mark_history_evicted();
    fixture.index.rebuild(&fixture.db).await.unwrap();
    assert_eq!(found(&fixture.index), before);
    let metadata = fixture.index.metadata_db().await.unwrap();
    assert_eq!(metadata.logical_log_bytes(), 0);
    assert_eq!(
        documents::rows_by_key(
            &metadata,
            &[source_key(&SearchContentType::Event, &fixture.events.plain)]
        )
        .await
        .unwrap()
        .len(),
        1
    );

    archive_for_test(&fixture.db).await;
    assert_eq!(hot_events(&fixture.db).await, 0);
    fixture.index.rebuild(&fixture.db).await.unwrap();
    assert_eq!(found(&fixture.index), before);

    fixture
        .db
        .execute_script(
            "INSERT INTO threads(id, project_id, name, created_at, updated_at)
                       VALUES ('th-a', 'p', 'alpha', 1, 1), ('th-b', 'p', 'beta', 1, 1);
                     UPDATE runs SET issue_id = 'issue-1';
                     UPDATE issues SET parent_thread_id = 'th-a' WHERE id = 'issue-1';
                     INSERT INTO issues(id, project_id, number, title, parent_issue_id, created_at, updated_at)
                       VALUES ('issue-2', 'p', 2, 'the sub task', 'issue-1', 1, 1);
                     INSERT INTO jobs(id, project_id, status, thread_id, created_at, updated_at)
                       VALUES ('job-th', 'p', 'complete', 'th-b', 1, 1);
                     INSERT INTO artifacts(id, job_id, artifact_type, data, created_at, updated_at)
                       VALUES ('art-th', 'job-th', 'plan', '{\"content\":\"the task notes\"}', 1, 1);
                     UPDATE jobs SET uri_segment = 'builder' WHERE id = 'job-1';
                     UPDATE executions SET seq = 1 WHERE id = 'exec-1';
                     UPDATE runs SET created_at = 11 WHERE id = 'run-2';",
        )
        .await
        .unwrap();
    fixture.index.rebuild(&fixture.db).await.unwrap();
    let under = |thread: &str| -> Vec<String> {
        let filters = SearchFilters {
            thread_id: Some(thread.to_string()),
            ..Default::default()
        };
        let mut ids: Vec<String> = fixture
            .index
            .search("task", Some(filters))
            .unwrap()
            .into_iter()
            .inspect(|hit| assert_eq!(hit.thread_id.as_deref(), Some(thread)))
            .map(|hit| hit.id)
            .collect();
        ids.sort();
        ids
    };
    let mut issue_one = vec![fixture.events.plain.clone(), "issue-2".to_string()];
    issue_one.sort();
    assert_eq!(under("th-a"), issue_one);
    assert_eq!(under("th-b"), vec!["art-th".to_string()]);

    fixture
        .db
        .execute(
            "UPDATE issues SET parent_thread_id = 'th-b' WHERE id = 'issue-1'",
            (),
        )
        .await
        .unwrap();
    fixture.index.apply_pending(&fixture.db).await.unwrap();
    assert!(under("th-a").is_empty());
    let mut moved = issue_one;
    moved.push("art-th".to_string());
    moved.sort();
    assert_eq!(under("th-b"), moved);

    let plain = source_key(&SearchContentType::Event, &fixture.events.plain);
    let meta = fixture
        .index
        .document_metadata(std::slice::from_ref(&plain))
        .await
        .unwrap()
        .remove(&plain)
        .expect("the packed event has a metadata row");
    assert_eq!(
        (
            meta.kind.as_str(),
            meta.uri_base.as_str(),
            meta.uri_tail.as_str()
        ),
        ("chat_turn", "project", "/1/1/builder/chat/turn/1")
    );
    assert_eq!(
        (
            meta.issue,
            meta.node.as_deref(),
            meta.turn,
            meta.thread_id.as_deref()
        ),
        (Some(1), Some("1/builder"), Some(1), Some("th-b"))
    );
    let stored = fixture
        .index
        .stored_documents(std::slice::from_ref(&plain), Some("task"))
        .unwrap();
    assert_eq!(stored[&plain].body, "the task");
    let excerpt = stored[&plain].snippet.as_ref().expect("a query excerpts");
    assert_eq!(excerpt.text, "the task");
    assert_eq!(&excerpt.text[excerpt.highlights[0].clone()], "task");
    let ranked = fixture
        .index
        .search_keys("task", &SearchFilters::default(), None, Some(2))
        .unwrap();
    assert_eq!(ranked.hits.len(), 2);
    assert!(ranked.matched > 2, "the count covers matches past the cap");
    let every = fixture
        .index
        .search_keys("task", &SearchFilters::default(), None, None)
        .unwrap();
    assert_eq!(every.matched, ranked.matched);
    assert_eq!(every.hits.len(), every.matched, "no cap keeps every match");

    struct Journal;
    #[async_trait::async_trait]
    impl ThreadRowSource for Journal {
        async fn rows(
            &self,
            _thread_id: &str,
            table: &str,
            pks: Option<&[String]>,
        ) -> DbResult<Vec<ThreadRowDoc>> {
            Ok(match (table, pks) {
                ("journal", Some(_)) => vec![ThreadRowDoc {
                    table: "journal".to_string(),
                    pk: "7".to_string(),
                    body: "note: the task journal".to_string(),
                    created_at: Some(5),
                }],
                _ => Vec::new(),
            })
        }
        async fn tables(&self, _thread_id: &str) -> DbResult<Vec<String>> {
            Ok(vec!["journal".to_string()])
        }
    }
    fixture.index.set_thread_row_source(Arc::new(Journal));
    fixture
        .db
        .execute_script(
            "INSERT INTO comments(id, issue_id, content, source, created_at, seq)
                       VALUES ('c-1', 'issue-1', 'a task comment', 'user', 1, 4);
                     INSERT INTO tenets(id, project_id, number, proposing_thread_id, statement,
                                        rationale, status, origin, proposer_principal_json,
                                        created_at, updated_at)
                       VALUES ('tenet-1', 'p', 9, 'th-a', 'Tasks stay small', 'the task rule',
                               'proposed', 'standing', '{}', 1, 1);
                     INSERT INTO search_outbox(id, source_table, source_id, content_type, op,
                                               status, created_at)
                       VALUES ('row-up', 'thread_rows', 'th-a:journal:7', 'thread_row', 'upsert',
                               'pending', 1);",
        )
        .await
        .unwrap();
    fixture.index.apply_pending(&fixture.db).await.unwrap();
    let keys = ["comment:c-1", "tenet:tenet-1", "thread_row:th-a:journal:7"].map(String::from);
    let rows = |metas: HashMap<String, SearchDocumentMeta>| -> Vec<Option<(String, String)>> {
        keys.iter()
            .map(|key| {
                metas
                    .get(key)
                    .map(|meta| (meta.kind.clone(), meta.uri_tail.clone()))
            })
            .collect()
    };
    assert_eq!(
        rows(fixture.index.document_metadata(&keys).await.unwrap()),
        vec![
            Some(("comment".to_string(), "/1/comments/4".to_string())),
            Some(("tenet".to_string(), "/tenets/9".to_string())),
            Some(("thread_row".to_string(), "/db/journal/7".to_string())),
        ]
    );
    assert_eq!(
        fixture.index.stored_documents(&keys, None).unwrap().len(),
        3
    );
    let comment_meta = fixture
        .index
        .document_metadata(&keys[..1])
        .await
        .unwrap()
        .remove(&keys[0])
        .unwrap();

    fixture
        .db
        .execute_script(
            "DELETE FROM comments WHERE id = 'c-1';
                     DELETE FROM tenets WHERE id = 'tenet-1';
                     INSERT INTO search_outbox(id, source_table, source_id, content_type, op,
                                               status, created_at)
                       VALUES ('row-sync', 'thread_rows', 'th-a:journal', 'thread_row', 'resync',
                               'pending', 2);",
        )
        .await
        .unwrap();
    fixture.index.apply_pending(&fixture.db).await.unwrap();
    assert_eq!(
        rows(fixture.index.document_metadata(&keys).await.unwrap()),
        vec![None, None, None]
    );
    assert!(fixture
        .index
        .stored_documents(&keys, None)
        .unwrap()
        .is_empty());

    let metadata = fixture.index.metadata_db().await.unwrap();
    documents::apply_changes(&metadata, vec![MetaChange::Upsert(Box::new(comment_meta))])
        .await
        .unwrap();
    fixture
        .db
        .execute_script(
            "INSERT INTO search_outbox(id, source_table, source_id, content_type, op,
                                               status, created_at)
                       VALUES ('c-replay', 'comments', 'c-1', 'comment', 'delete', 'pending', 3);",
        )
        .await
        .unwrap();
    fixture
        .index
        .apply_pending_in_projects(&fixture.db, &["p".to_string()])
        .await
        .unwrap();
    assert!(fixture
        .index
        .document_metadata(&keys[..1])
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn a_rebuild_that_cannot_read_a_pack_fails_before_deleting() {
    let fixture = packed("search-offline").await;
    archive_for_test(&fixture.db).await;
    fixture.index.rebuild(&fixture.db).await.unwrap();
    let before = found(&fixture.index);
    assert_eq!(before[0], vec![fixture.events.plain.clone()]);

    fixture
        .db
        .execute(
            "UPDATE history_tier SET content_hash = ?1",
            ("f".repeat(64),),
        )
        .await
        .unwrap();
    assert!(fixture.index.rebuild(&fixture.db).await.is_err());
    assert_eq!(found(&fixture.index), before);
}

#[tokio::test]
async fn a_renumber_that_cannot_read_a_pack_waits_without_holding_other_work() {
    let fixture = packed("search-renumber-offline").await;
    let (db, index) = (&fixture.db, &fixture.index);
    archive_for_test(db).await;
    index.rebuild(db).await.unwrap();
    let key = source_key(&SearchContentType::Event, &fixture.events.second_run);
    let turn = || async {
        index
            .document_metadata(std::slice::from_ref(&key))
            .await
            .unwrap()[&key]
            .turn
    };
    index
        .metadata_db()
        .await
        .unwrap()
        .execute(
            "UPDATE search_documents SET turn = 1, uri_tail = '/1/1/builder/chat/turn/1'
                      WHERE key = ?1",
            (key.clone(),),
        )
        .await
        .unwrap();
    let content_hash = db
        .query_one("SELECT content_hash FROM history_tier", (), |row| {
            row.text(0)
        })
        .await
        .unwrap();
    db.execute(
        "UPDATE history_tier SET content_hash = ?1",
        ("f".repeat(64),),
    )
    .await
    .unwrap();

    let mut queue = String::from(
        "UPDATE search_outbox SET status = 'applied';
                 INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
                   VALUES ('renumber', 'job_turns', 'job-1', 'event', 'resync', 'pending', 1);",
    );
    for n in 1..DRAIN_BATCH {
        queue.push_str(&format!(
            "INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
                       VALUES ('filler-{n}', 'events', 'absent-{n}', 'event', 'upsert', 'pending', 1);"
        ));
    }
    queue.push_str(
        "INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
                   VALUES ('issue-next', 'p', 90, 'quokkarine beyond the batch', 1, 1);",
    );
    db.execute_script(&queue).await.unwrap();

    index.apply_pending(db).await.unwrap();
    assert!(index.search("quokkarine", None).unwrap().is_empty());
    index.apply_pending(db).await.unwrap();
    assert_eq!(index.search("quokkarine", None).unwrap().len(), 1);
    assert!(
        !search_work_due(db).await.unwrap(),
        "a deferred renumber leaves the worker free to run the next backfill step"
    );
    assert_eq!(turn().await, Some(1));
    let waiting = || async {
        db.query_all(
            "SELECT id FROM search_outbox WHERE status = 'pending'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
    };
    assert_eq!(waiting().await, ["renumber"]);

    db.execute("UPDATE history_tier SET content_hash = ?1", (content_hash,))
        .await
        .unwrap();
    db.execute(
        "UPDATE search_outbox SET created_at = 1 WHERE id = 'renumber'",
        (),
    )
    .await
    .unwrap();
    assert!(search_work_due(db).await.unwrap());
    index.apply_pending(db).await.unwrap();
    assert_eq!(turn().await, Some(2));
    assert!(waiting().await.is_empty());
}
