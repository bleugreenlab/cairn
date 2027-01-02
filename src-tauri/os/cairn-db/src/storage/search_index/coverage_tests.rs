use std::sync::Arc;

use super::event_documents::INDEXED_EVENT_TYPES;
use super::record_sources::{message_parties, MessageParties};
use super::search_document::{admit_time, SearchDocument, MAX_FUTURE_SECS};
use super::*;
use crate::models::{SearchContentType, SearchFilters};
use crate::storage::{DbResult, LocalDb, RowExt};

struct Fixture {
    _dirs: (tempfile::TempDir, tempfile::TempDir),
    db: LocalDb,
    index: SearchIndex,
}

async fn fixture() -> Fixture {
    let db_dir = tempfile::tempdir().unwrap();
    let index_dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(db_dir.path().join("coverage.db"))
        .await
        .unwrap();
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p', 'w', 'P', 'proj', '/tmp/p', 1, 1);
         INSERT INTO threads(id, project_id, name, created_at, updated_at)
           VALUES ('th-a', 'p', 'alpha', 1, 1), ('th-b', 'p', 'beta', 1, 1),
                  ('th-d', 'p', 'delta', 1, 1);
         INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
           VALUES ('issue-c', 'p', 7, 'the cc target', 1, 1);
         INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
           VALUES ('exec-c', 'recipe', 'issue-c', 'p', 'running', 1, 1);
         INSERT INTO jobs(id, project_id, status, thread_id, created_at, updated_at)
           VALUES ('job-a', 'p', 'running', 'th-a', 1, 1), ('job-b', 'p', 'running', 'th-b', 1, 1),
                  ('job-d', 'p', 'running', 'th-d', 1, 1);
         INSERT INTO jobs(id, execution_id, issue_id, project_id, status, node_name, uri_segment,
                          created_at, updated_at)
           VALUES ('job-c', 'exec-c', 'issue-c', 'p', 'running', 'Builder', 'builder', 1, 1);
         INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
           VALUES ('run-a', 'p', 'job-a', 'running', 's-a', 1, 1);
         INSERT INTO runs(id, issue_id, project_id, job_id, status, session_id, created_at, updated_at)
           VALUES ('run-c', 'issue-c', 'p', 'job-c', 'running', 's-c', 1, 1);",
    )
    .await
    .unwrap();
    let index = SearchIndex::open_or_create(index_dir.path()).unwrap();
    index.rebuild(&db).await.unwrap();
    Fixture {
        _dirs: (db_dir, index_dir),
        db,
        index,
    }
}

fn ids(index: &SearchIndex, query: &str, filters: SearchFilters) -> Vec<String> {
    let mut ids: Vec<String> = index
        .search(query, Some(filters))
        .unwrap()
        .into_iter()
        .map(|hit| hit.id)
        .collect();
    ids.sort();
    ids
}

fn kind(content_type: &str) -> SearchFilters {
    SearchFilters {
        content_types: Some(vec![content_type.to_string()]),
        ..Default::default()
    }
}

async fn meta(index: &SearchIndex, key: &str) -> SearchDocumentMeta {
    index
        .document_metadata(&[key.to_string()])
        .await
        .unwrap()
        .remove(key)
        .unwrap_or_else(|| panic!("{key} has a metadata row"))
}

async fn seed_messages(db: &LocalDb) {
    db.execute_script(
        "INSERT INTO messages(id, channel_type, channel_id, sender_run_id, sender_name, content,
                              created_at)
           VALUES ('m-direct', 'direct', NULL, 'run-a', 'cairn://p/proj/t/alpha',
                   'the quokkarine plan', 1796000000);
         INSERT INTO message_recipients(message_id, position, recipient_job_id, created_at)
           VALUES ('m-direct', 0, 'job-b', 1796000000), ('m-direct', 1, 'job-c', 1796000000);
         INSERT INTO messages(id, channel_type, channel_id, sender_run_id, sender_name, content,
                              created_at)
           VALUES ('m-issue', 'issue', 'proj/7', NULL, 'system', 'quokkarine started working',
                   1796000001),
                  ('m-thread', 'thread', 'th-b', 'run-a', 'cairn://p/proj/t/alpha',
                   'quokkarine thread note', 1796000002),
                  ('m-cadence', 'thread', 'th-d', NULL, 'main cadence',
                   'quokkarine cadence notice', 1796000003);",
    )
    .await
    .unwrap();
}

async fn seed_sender_identities(db: &LocalDb) {
    db.execute_script(
        r#"INSERT INTO messages(id, channel_type, channel_id, sender_run_id, sender_name, content,
                              created_at, sender_appearance_json, sender_label)
           VALUES ('m-remote', 'thread', 'th-d', NULL, 'mitch via Tablet', 'bilimbi remote',
                   1796000010,
                   '{"principal":{"kind":"machine","device_id":"desk"},"transport":"remote_client"}',
                   'mitch via Tablet'),
                  ('m-spoof', 'thread', 'th-d', 'run-a', 'operator via spoof', 'bilimbi spoof',
                   1796000011, NULL, NULL),
                  ('m-client', 'thread', 'th-d', NULL, 'cairn://models/clients/c1', 'bilimbi client',
                   1796000012,
                   '{"principal":{"kind":"external","provider":"cairn","namespace":"client","id":"c1"}}',
                   'operator'),
                  ('m-broken', 'thread', 'th-d', NULL, 'operator', 'bilimbi broken', 1796000013,
                   'not json', NULL),
                  ('m-channel', 'thread', 'th-d', NULL, 'operator via imessage', 'bilimbi channel',
                   1796000014, NULL, NULL),
                  ('m-notice', 'thread', 'th-d', 'run-a', 'system', 'bilimbi notice', 1796000015,
                   NULL, NULL);"#,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_message_role_follows_the_sender_identity_not_its_label() {
    let fixture = fixture().await;
    seed_sender_identities(&fixture.db).await;
    fixture.index.apply_pending(&fixture.db).await.unwrap();
    let role = |role: &str| SearchFilters {
        role: Some(role.to_string()),
        ..kind("message")
    };
    let index = &fixture.index;
    assert_eq!(
        ids(index, "bilimbi", role("operator")),
        ["m-channel", "m-remote"]
    );
    assert_eq!(
        ids(index, "bilimbi", role("agent")),
        ["m-broken", "m-client", "m-spoof"]
    );
    assert_eq!(ids(index, "bilimbi", role("system")), ["m-notice"]);

    fixture
        .db
        .execute_script(
            "UPDATE search_outbox SET status = 'applied';
             UPDATE search_backfills SET completed_at = 1;
             UPDATE search_backfills
                SET completed_at = NULL, cursor_rowid = 0, enqueued = 0, started_at = NULL,
                    upper_rowid = (SELECT max(rowid) FROM messages)
              WHERE name = 'messages-sender-identity-v1';",
        )
        .await
        .unwrap();
    let step = backfill::enqueue_step(&fixture.db).await.unwrap().unwrap();
    assert_eq!(
        (step.name.as_str(), step.queued),
        ("messages-sender-identity-v1", 4)
    );
}

#[tokio::test]
async fn messages_are_found_from_every_party_and_address_themselves() {
    let fixture = fixture().await;
    seed_messages(&fixture.db).await;
    fixture.index.apply_pending(&fixture.db).await.unwrap();
    let index = &fixture.index;

    let all = ["m-cadence", "m-direct", "m-issue", "m-thread"].map(String::from);
    assert_eq!(ids(index, "quokkarine", kind("message")), all);
    assert_eq!(ids(index, "quokkarine", SearchFilters::default()), all);

    let within = |thread: &str| SearchFilters {
        thread_id: Some(thread.to_string()),
        ..Default::default()
    };
    assert_eq!(
        ids(index, "quokkarine", within("th-a")),
        ["m-direct", "m-thread"]
    );
    assert_eq!(
        ids(index, "quokkarine", within("th-b")),
        ["m-direct", "m-thread"]
    );
    assert_eq!(ids(index, "quokkarine", within("th-d")), ["m-cadence"]);
    let issue = SearchFilters {
        issue_id: Some("issue-c".to_string()),
        ..Default::default()
    };
    assert_eq!(ids(index, "quokkarine", issue), ["m-direct", "m-issue"]);

    let role = |role: &str| SearchFilters {
        role: Some(role.to_string()),
        ..kind("message")
    };
    assert_eq!(
        ids(index, "quokkarine", role("system")),
        ["m-cadence", "m-issue"]
    );
    assert_eq!(
        ids(index, "quokkarine", role("agent")),
        ["m-direct", "m-thread"]
    );

    let direct = meta(index, "message:m-direct").await;
    assert_eq!(
        (direct.uri_base.as_str(), direct.uri_tail.as_str()),
        ("project", "/messages/1")
    );
    assert_eq!(
        direct.title,
        "from cairn://p/proj/t/alpha to cairn://p/proj/t/beta, cairn://p/proj/7/1/builder"
    );
    assert_eq!(direct.thread_id.as_deref(), Some("th-b"));
    let issue_notice = meta(index, "message:m-issue").await;
    assert_eq!(
        (issue_notice.issue, issue_notice.uri_tail.as_str()),
        (Some(7), "/messages/2")
    );
    assert_eq!(issue_notice.title, "from system to cairn://p/proj/7");
    assert_eq!(
        ids(
            index,
            "builder",
            SearchFilters {
                title_only: true,
                ..kind("message")
            }
        ),
        ["m-direct"]
    );

    let metadata = index.metadata_db().await.unwrap();
    let parties = metadata
        .query_all(
            "SELECT COALESCE(thread_id, ''), COALESCE(issue, 0) FROM search_document_parties
              WHERE key = 'message:m-direct' ORDER BY 1, 2",
            (),
            |row| Ok((row.text(0)?, row.i64(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(parties, [(String::new(), 7), ("th-a".to_string(), 0)]);

    index.rebuild(&fixture.db).await.unwrap();
    assert_eq!(
        ids(index, "quokkarine", within("th-a")),
        ["m-direct", "m-thread"]
    );
    assert_eq!(meta(index, "message:m-direct").await.title, direct.title);
}

#[tokio::test]
async fn artifact_bodies_labels_verdicts_and_assistant_turns_are_indexed() {
    let fixture = fixture().await;
    fixture
        .db
        .execute_script(
            "INSERT INTO artifacts(id, job_id, artifact_type, data, created_at, updated_at)
               VALUES ('pr-1', 'job-c', 'create-pr',
                       '{\"title\":\"Widen search\",\"body\":\"the zanzibarite body\"}', 5, 5),
                      ('plan-1', 'job-c', 'plan', '{\"content\":\"marmalite and oldword\"}', 6, 6),
                      ('plan-2', 'job-c', 'plan', '{\"content\":\"marmalite revised\"}', 7, 7),
                      ('blank-1', 'job-c', 'report', '{\"title\":\" \\n\\t \",\"body\":\"b\"}', 3, 3),
                      ('num-1', 'job-c', 'verification', '{\"title\":5,\"body\":\"b\"}', 4, 4);
             INSERT INTO labels(id, workspace_id, name, color, created_at, updated_at)
               VALUES ('l-1', 'w', 'urgentish', '#f00', 1, 1);
             INSERT INTO issue_labels(issue_id, label_id, created_at) VALUES ('issue-c', 'l-1', 2);
             INSERT INTO tenets(id, project_id, number, proposing_thread_id, statement, rationale,
                                status, origin, proposer_principal_json, created_at, updated_at)
               VALUES ('tenet-1', 'p', 3, 'th-a', 'Keep it small', 'why', 'proposed',
                       'standing', '{}', 1, 1);
             INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                                created_at)
               VALUES ('ev-live', 'run-c', 's-c', 1, 1, 'assistant',
                       '{\"content\":\"a live xylocarp reply\"}', 8);",
        )
        .await
        .unwrap();
    fixture.index.apply_pending(&fixture.db).await.unwrap();
    let index = &fixture.index;

    assert_eq!(ids(index, "zanzibarite", kind("artifact")), ["pr-1"]);
    assert_eq!(
        ids(index, "marmalite", kind("artifact")),
        ["plan-1", "plan-2"]
    );
    let (first, second) = (
        meta(index, "artifact:plan-1").await,
        meta(index, "artifact:plan-2").await,
    );
    assert_eq!(first.uri_tail, second.uri_tail);
    assert_eq!(first.uri_tail, "/7/1/builder/artifact");
    let newest = index
        .newest_artifact_versions(&[documents::DocumentAddress::of(&first)])
        .await
        .unwrap();
    assert_eq!(newest.values().copied().collect::<Vec<_>>(), [7]);

    for (key, title) in [
        ("artifact:pr-1", "Widen search"),
        ("artifact:plan-1", "plan"),
        ("artifact:blank-1", "report"),
        ("artifact:num-1", "verification"),
    ] {
        assert_eq!(meta(index, key).await.title, title, "{key}");
    }

    assert_eq!(ids(index, "urgentish", kind("issue")), ["issue-c"]);
    fixture
        .db
        .execute("DELETE FROM issue_labels WHERE issue_id = 'issue-c'", ())
        .await
        .unwrap();
    index.apply_pending(&fixture.db).await.unwrap();
    assert!(ids(index, "urgentish", kind("issue")).is_empty());

    fixture
        .db
        .execute(
            "UPDATE tenets SET status = 'approved', verdict = 'yes', comment = 'a gloriosa reason',
                    updated_at = 2
              WHERE id = 'tenet-1'",
            (),
        )
        .await
        .unwrap();
    index.apply_pending(&fixture.db).await.unwrap();
    assert_eq!(ids(index, "gloriosa", kind("tenet")), ["tenet-1"]);

    assert_eq!(ids(index, "xylocarp", kind("event")), ["ev-live"]);
}

#[tokio::test]
async fn the_event_triggers_queue_exactly_the_indexed_event_types() {
    let fixture = fixture().await;
    for trigger in ["search_events_insert", "search_events_update"] {
        let sql = fixture
            .db
            .query_one(
                "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?1",
                (trigger,),
                |row| row.text(0),
            )
            .await
            .unwrap();
        let list = sql
            .split_once("event_type IN (")
            .and_then(|(_, rest)| rest.split_once(')'))
            .map(|(list, _)| list)
            .unwrap_or_else(|| panic!("{trigger} filters by event type: {sql}"));
        let mut types: Vec<&str> = list
            .split(',')
            .map(|value| value.trim().trim_matches('\''))
            .collect();
        types.sort();
        assert_eq!(types, INDEXED_EVENT_TYPES, "{trigger}");
    }
}

struct Notes;

#[async_trait::async_trait]
impl ThreadRowSource for Notes {
    async fn rows(
        &self,
        _thread_id: &str,
        table: &str,
        pks: Option<&[String]>,
    ) -> DbResult<Vec<ThreadRowDoc>> {
        let all = [
            ("1", 1_700_000_000),
            ("2", 1_700_000_100_000),
            ("3", 4_102_444_800),
        ];
        Ok(all
            .into_iter()
            .filter(|(pk, _)| pks.is_none_or(|pks| pks.iter().any(|key| key == pk)))
            .map(|(pk, created_at)| ThreadRowDoc {
                table: table.to_string(),
                pk: pk.to_string(),
                body: format!("note: the pelagine row {pk}"),
                created_at: Some(created_at),
            })
            .collect())
    }

    async fn tables(&self, _thread_id: &str) -> DbResult<Vec<String>> {
        Ok(vec!["notes".to_string()])
    }
}

#[tokio::test]
async fn every_document_time_is_seconds_and_a_far_future_one_is_refused() {
    let fixture = fixture().await;
    fixture.index.set_thread_row_source(Arc::new(Notes));
    fixture.index.rebuild(&fixture.db).await.unwrap();
    let index = &fixture.index;
    let bounded = |since: Option<i64>, until: Option<i64>| SearchFilters {
        since,
        until,
        ..kind("thread_row")
    };
    let rows = |ids: &[&str]| -> Vec<String> {
        ids.iter()
            .map(|pk| format!("th-a:notes:{pk}"))
            .chain(ids.iter().map(|pk| format!("th-b:notes:{pk}")))
            .chain(ids.iter().map(|pk| format!("th-d:notes:{pk}")))
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect()
    };
    assert_eq!(
        ids(index, "pelagine", bounded(None, None)),
        rows(&["1", "2"])
    );
    assert!(ids(index, "pelagine", bounded(Some(1_750_000_000), None)).is_empty());
    assert_eq!(
        ids(index, "pelagine", bounded(None, Some(1_750_000_000))),
        rows(&["1", "2"])
    );
    assert_eq!(
        meta(index, "thread_row:th-a:notes:2").await.created_at,
        1_700_000_100
    );

    seed_messages(&fixture.db).await;
    fixture
        .db
        .execute_script(
            "INSERT INTO artifacts(id, job_id, artifact_type, data, created_at, updated_at)
               VALUES ('art', 'job-c', 'plan', '{\"content\":\"x\"}', 1796000000, 1796000000);
             INSERT INTO comments(id, issue_id, content, source, created_at, seq)
               VALUES ('c-1', 'issue-c', 'a comment', 'user', 1796000000, 1);
             UPDATE issues SET created_at = 1796000000;
             UPDATE threads SET updated_at = 1796000000;",
        )
        .await
        .unwrap();
    index.rebuild(&fixture.db).await.unwrap();
    let now = chrono::Utc::now().timestamp();
    let metadata = index.metadata_db().await.unwrap();
    let times = metadata
        .query_all(
            "SELECT kind, min(created_at), max(created_at) FROM search_documents GROUP BY kind",
            (),
            |row| Ok((row.text(0)?, row.i64(1)?, row.i64(2)?)),
        )
        .await
        .unwrap();
    assert!(times.len() >= 5, "{times:?}");
    for (kind, min, max) in times {
        assert!(
            min >= 946_684_800 && max <= now + MAX_FUTURE_SECS,
            "{kind}: {min}..{max}"
        );
    }
}

#[test]
fn a_document_dated_past_thirty_years_ahead_is_refused() {
    let document = |created_at| SearchDocument {
        source_id: "x".to_string(),
        content_type: SearchContentType::ThreadRow,
        project_id: "p".to_string(),
        issue_id: None,
        job_id: None,
        thread_id: None,
        role: String::new(),
        title: String::new(),
        body: String::new(),
        operator_authored: None,
        authored_event: None,
        created_at,
        turn_id: None,
        party_threads: Vec::new(),
        party_issues: Vec::new(),
        recipient_jobs: Vec::new(),
    };
    let now = 1_796_000_000;
    assert_eq!(admit_time(&document(now), now), Ok(()));
    assert_eq!(
        admit_time(&document(4_102_444_800), now),
        Err(FutureTimestamp {
            key: "thread_row:x".to_string(),
            created_at: 4_102_444_800
        })
    );
    assert_eq!(epoch_seconds(1_796_000_000_123), 1_796_000_000);
    assert_eq!(epoch_seconds(1_796_000_000), 1_796_000_000);
    assert!(admit_time(&document(epoch_seconds(1_796_000_000_000_000)), now).is_err());
}

#[test]
fn message_parties_parse_in_position_order() {
    let unit = '\u{1f}';
    let record = '\u{1e}';
    let recipients = format!("1{unit}job-c{unit}{unit}issue-c{record}0{unit}job-b{unit}th-b{unit}");
    let sender = format!("job-a{unit}th-a{unit}");
    assert_eq!(
        message_parties(Some(&recipients), Some(&sender)),
        MessageParties {
            recipient_jobs: vec!["job-b".to_string(), "job-c".to_string()],
            threads: vec!["th-b".to_string(), "th-a".to_string()],
            issues: vec!["issue-c".to_string()],
        }
    );
    assert_eq!(message_parties(None, None), MessageParties::default());
}

#[tokio::test]
async fn a_backfill_resumes_at_its_cursor_and_queues_each_row_once() {
    let fixture = fixture().await;
    fixture
        .db
        .execute_script(
            "INSERT INTO messages(rowid, id, channel_type, channel_id, sender_name, content,
                                  created_at)
               VALUES (1, 'old-1', 'issue', 'proj/7', 'system', 'tamarillo one', 1796000000),
                      (3000, 'old-2', 'issue', 'proj/7', 'system', 'tamarillo two', 1796000001);
             UPDATE search_outbox SET status = 'applied';
             UPDATE search_backfills SET completed_at = 1;
             UPDATE search_backfills
                SET completed_at = NULL, cursor_rowid = 0, enqueued = 0, started_at = NULL,
                    upper_rowid = (SELECT max(rowid) FROM messages)
              WHERE name = 'messages-v1';",
        )
        .await
        .unwrap();
    assert!(ids(&fixture.index, "tamarillo", kind("message")).is_empty());

    let first = backfill::enqueue_step(&fixture.db).await.unwrap().unwrap();
    assert_eq!(
        (
            first.name.as_str(),
            first.queued,
            first.started,
            first.completed
        ),
        ("messages-v1", 1, true, None)
    );
    fixture.index.apply_pending(&fixture.db).await.unwrap();
    assert_eq!(ids(&fixture.index, "tamarillo", kind("message")), ["old-1"]);

    let Fixture { _dirs, db, index } = fixture;
    drop(index);
    let index = SearchIndex::open_or_create(_dirs.1.path()).unwrap();
    let second = backfill::enqueue_step(&db).await.unwrap().unwrap();
    assert_eq!((second.queued, second.enqueued), (1, 2));
    assert!(second.completed.is_some());
    index.apply_pending(&db).await.unwrap();
    assert_eq!(backfill::enqueue_step(&db).await.unwrap(), None);

    db.execute(
        "UPDATE search_backfills SET completed_at = NULL, cursor_rowid = 0
          WHERE name = 'messages-v1'",
        (),
    )
    .await
    .unwrap();
    while backfill::enqueue_step(&db).await.unwrap().is_some() {}
    index.apply_pending(&db).await.unwrap();
    assert_eq!(
        ids(&index, "tamarillo", kind("message")),
        ["old-1", "old-2"]
    );
    let metadata = index.metadata_db().await.unwrap();
    assert_eq!(
        metadata
            .query_one(
                "SELECT count(*) FROM search_documents WHERE kind = 'message'",
                (),
                |row| row.i64(0)
            )
            .await
            .unwrap(),
        2
    );
    let completed = db
        .query_one(
            "SELECT count(*) FROM search_backfills WHERE completed_at IS NULL",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(completed, 0);

    db.execute("UPDATE search_backfills SET completed_at = NULL", ())
        .await
        .unwrap();
    index.rebuild(&db).await.unwrap();
    assert_eq!(backfill::enqueue_step(&db).await.unwrap(), None);
}

async fn seed_later_sessions(db: &LocalDb) {
    db.execute_script(
        "INSERT INTO jobs(id, parent_job_id, project_id, status, node_name, uri_segment,
                          created_at, updated_at)
           VALUES ('job-t', 'job-c', 'p', 'running', 'Explore', 'explore', 1, 1);
         INSERT INTO runs(id, issue_id, project_id, job_id, status, session_id, created_at, updated_at)
           VALUES ('run-t', 'issue-c', 'p', 'job-t', 'running', 's-t', 1, 1);
         INSERT INTO runs(id, issue_id, project_id, job_id, status, session_id, created_at, updated_at)
           VALUES ('run-t2', 'issue-c', 'p', 'job-t', 'running', 's-t2', 2, 2);
         INSERT INTO runs(id, issue_id, project_id, job_id, status, session_id, created_at, updated_at)
           VALUES ('run-c2', 'issue-c', 'p', 'job-c', 'running', 's-c2', 2, 2);
         INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
           VALUES ('run-a2', 'p', 'job-a', 'running', 's-a2', 2, 2);
         INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
           VALUES ('c-1', 's-c', 'run-c', 'job-c', 1, 'complete', 1, 1),
                  ('a-1', 's-a', 'run-a', 'job-a', 1, 'complete', 1, 1),
                  ('a-2', 's-a', 'run-a', 'job-a', 2, 'complete', 1, 1),
                  ('t-1', 's-t', 'run-t', 'job-t', 1, 'complete', 1, 1);
         UPDATE search_outbox SET status = 'applied';
         INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
           VALUES ('c2-1', 's-c2', 'run-c2', 'job-c', 1, 'complete', 2, 2),
                  ('a2-1', 's-a2', 'run-a2', 'job-a', 1, 'complete', 2, 2),
                  ('t2-1', 's-t2', 'run-t2', 'job-t', 1, 'complete', 2, 2);
         INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                            created_at, turn_id)
           VALUES ('ev-c', 'run-c2', 's-c2', 1, 2, 'assistant', '{\"content\":\"one\"}', 2, 'c2-1'),
                  ('ev-a', 'run-a2', 's-a2', 1, 2, 'assistant', '{\"content\":\"two\"}', 2, 'a2-1'),
                  ('ev-t', 'run-t2', 's-t2', 1, 2, 'assistant', '{\"content\":\"three\"}', 2, 't2-1');",
    )
    .await
    .unwrap();
}

async fn queued_renumbers(db: &LocalDb) -> Vec<String> {
    db.query_all(
        "SELECT source_id FROM search_outbox
          WHERE source_table = 'job_turns' AND status = 'pending' ORDER BY source_id",
        (),
        |row| row.text(0),
    )
    .await
    .unwrap()
}

async fn transcript_number(db: &LocalDb, job: &'static str, turn: &str) -> Option<i64> {
    db.read(|conn| {
        Box::pin(
            async move { crate::storage::address_lookup::job_turn_number_map(conn, job).await },
        )
    })
    .await
    .unwrap()
    .get(turn)
    .copied()
    .map(i64::from)
}

#[tokio::test]
async fn a_later_session_turn_is_stored_under_the_number_its_transcript_prints() {
    let fixture = fixture().await;
    let (db, index) = (&fixture.db, &fixture.index);
    seed_later_sessions(db).await;
    assert!(
        queued_renumbers(db).await.is_empty(),
        "a turn of the newest session moves no other number"
    );
    index.apply_pending(db).await.unwrap();

    for (key, job, turn, number, tail) in [
        ("event:ev-c", "job-c", "c2-1", 2, "/7/1/builder/chat/turn/2"),
        ("event:ev-a", "job-a", "a2-1", 3, "/chat/turn/3"),
        (
            "event:ev-t",
            "job-t",
            "t2-1",
            2,
            "/7/1/builder/task/explore/chat/turn/2",
        ),
    ] {
        let row = meta(index, key).await;
        assert_eq!((row.turn, row.uri_tail.as_str()), (Some(number), tail));
        assert_eq!(row.turn, transcript_number(db, job, turn).await, "{key}");
    }

    db.execute(
        "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
         VALUES ('c-late', 's-c', 'run-c', 'job-c', 2, 'complete', 3, 3)",
        (),
    )
    .await
    .unwrap();
    assert_eq!(queued_renumbers(db).await, ["job-c"]);
    index.apply_pending(db).await.unwrap();
    let row = meta(index, "event:ev-c").await;
    assert_eq!(
        (row.turn, row.uri_tail.as_str()),
        (Some(3), "/7/1/builder/chat/turn/3")
    );
    assert_eq!(row.turn, transcript_number(db, "job-c", "c2-1").await);

    db.execute(
        "UPDATE turns SET session_id = 's-c2', sequence = 2 WHERE id = 'c-late'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(queued_renumbers(db).await, ["job-c"]);
    index.apply_pending(db).await.unwrap();
    assert_eq!(meta(index, "event:ev-c").await.turn, Some(2));
}

#[tokio::test]
async fn a_renumber_never_drops_a_pending_delete_of_the_same_job() {
    let fixture = fixture().await;
    seed_later_sessions(&fixture.db).await;
    fixture.index.apply_pending(&fixture.db).await.unwrap();
    assert_eq!(ids(&fixture.index, "one", kind("event")), ["ev-c"]);
    fixture
        .db
        .execute_script(
            "INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
               VALUES ('gone', 'jobs', 'job-c', 'event', 'delete', 'pending', 1),
                      ('renumber', 'job_turns', 'job-c', 'event', 'resync', 'pending', 1);",
        )
        .await
        .unwrap();
    fixture.index.apply_pending(&fixture.db).await.unwrap();
    assert!(ids(&fixture.index, "one", kind("event")).is_empty());
}

#[tokio::test]
async fn the_turn_number_backfill_queues_each_job_with_several_sessions_once() {
    let fixture = fixture().await;
    let db = &fixture.db;
    seed_later_sessions(db).await;
    db.execute_script(
        "INSERT INTO jobs(rowid, id, project_id, status, created_at, updated_at)
           VALUES (1000, 'job-far', 'p', 'running', 1, 1);
         UPDATE search_outbox SET status = 'applied';
         UPDATE search_backfills SET completed_at = 1 WHERE name <> 'job-turn-numbers-v1';
         UPDATE search_backfills
            SET completed_at = NULL, cursor_rowid = 0, enqueued = 0, started_at = NULL,
                upper_rowid = (SELECT max(rowid) FROM jobs)
          WHERE name = 'job-turn-numbers-v1';",
    )
    .await
    .unwrap();
    let first = backfill::enqueue_step(db).await.unwrap().unwrap();
    assert_eq!(
        (first.name.as_str(), first.queued, first.completed),
        ("job-turn-numbers-v1", 3, None)
    );
    assert_eq!(queued_renumbers(db).await, ["job-a", "job-c", "job-t"]);
    while let Some(step) = backfill::enqueue_step(db).await.unwrap() {
        assert_eq!(step.queued, 0);
    }
}

#[tokio::test]
async fn the_turn_triggers_seek_their_runs() {
    let fixture = fixture().await;
    for trigger in [
        "turns_renumber_search_on_insert",
        "turns_renumber_search_on_move",
    ] {
        let sql = fixture
            .db
            .query_one(
                "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?1",
                (trigger,),
                |row| row.text(0),
            )
            .await
            .unwrap();
        let condition = sql
            .split_once("EXISTS (")
            .and_then(|(_, rest)| rest.split_once("BEGIN"))
            .and_then(|(condition, _)| condition.trim().strip_suffix(')'))
            .unwrap_or_else(|| panic!("{trigger} probes for a later run: {sql}"))
            .replace("NEW.job_id", "?1")
            .replace("NEW.session_id", "?2")
            .replace("OLD.session_id", "?2");
        let plan =
            crate::storage::query_plan(&fixture.db, &condition, vec!["job-c".into(), "s-c".into()])
                .await;
        assert!(plan.contains("idx_runs_job_id"), "{trigger}\n{plan}");
        assert!(!plan.contains("SCAN"), "{trigger}\n{plan}");
    }
}

#[tokio::test]
async fn the_artifact_title_backfill_retitles_artifacts_indexed_before_it() {
    let fixture = fixture().await;
    let seeded = fixture
        .db
        .query_one(
            "SELECT count(*) FROM search_backfills WHERE name = 'artifacts-title-v1'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(seeded, 1);

    fixture
        .db
        .execute_script(
            "INSERT INTO artifacts(id, job_id, artifact_type, data, created_at, updated_at)
               VALUES ('pr-old', 'job-c', 'create-pr',
                       '{\"title\":\"Widen search\",\"body\":\"the quandong body\"}', 5, 5);
             UPDATE search_outbox SET status = 'applied';
             UPDATE search_backfills SET completed_at = 1;
             UPDATE search_backfills
                SET completed_at = NULL, cursor_rowid = 0, enqueued = 0, started_at = NULL,
                    upper_rowid = (SELECT max(rowid) FROM artifacts)
              WHERE name = 'artifacts-title-v1';",
        )
        .await
        .unwrap();
    assert!(ids(&fixture.index, "quandong", kind("artifact")).is_empty());

    let mut steps = Vec::new();
    while let Some(step) = backfill::enqueue_step(&fixture.db).await.unwrap() {
        steps.push(step.name);
    }
    assert_eq!(steps, ["artifacts-title-v1"]);
    fixture.index.apply_pending(&fixture.db).await.unwrap();
    assert_eq!(
        ids(&fixture.index, "quandong", kind("artifact")),
        ["pr-old"]
    );
    assert_eq!(
        meta(&fixture.index, "artifact:pr-old").await.title,
        "Widen search"
    );
}
