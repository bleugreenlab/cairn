use super::*;
use crate::storage::events::history::{EventFilter, HistoryReader};
use crate::storage::history_pack::testing::{
    archive_at, archive_for_test, fingerprint, publish_for_test, resolve_fixture_issue,
    seed_fixture_execution, ARCHIVE_NOW,
};

const DAY: i64 = 86_400;

async fn fixture_db(name: &str) -> (tempfile::TempDir, LocalDb) {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join(format!("{name}.db")))
        .await
        .unwrap();
    (temp, db)
}

async fn count(db: &LocalDb, sql: &str) -> i64 {
    db.query_one(sql, (), |row| row.i64(0)).await.unwrap()
}

async fn hot_rows(db: &LocalDb) -> [i64; 4] {
    [
        count(db, "SELECT COUNT(*) FROM events").await,
        count(db, "SELECT COUNT(*) FROM event_vibes").await,
        count(db, "SELECT COUNT(*) FROM event_read_tokens").await,
        count(db, "SELECT COUNT(*) FROM tool_invocations").await,
    ]
}

async fn transcript(db: &LocalDb) -> Vec<String> {
    let mut reader = HistoryReader::new(db);
    let mut rows = Vec::new();
    for run in ["run-1", "run-2"] {
        let page = reader
            .run_events_page(run, i64::MIN, 1_000, EventFilter::default())
            .await
            .unwrap();
        rows.extend(fingerprint(&page.rows));
    }
    rows
}

async fn packed_and_resolved(name: &str) -> (tempfile::TempDir, LocalDb) {
    let (temp, db) = fixture_db(name).await;
    seed_fixture_execution(&db, name).await;
    resolve_fixture_issue(&db, 1).await;
    publish_for_test(&db, "exec-1").await;
    (temp, db)
}

fn passed(tallies: &[ArchiveTally]) -> Vec<String> {
    tallies
        .iter()
        .flat_map(|tally| tally.passed.clone())
        .collect()
}

#[tokio::test]
async fn a_proven_execution_leaves_the_database_and_reads_the_same_from_its_pack() {
    let (_temp, db) = packed_and_resolved("archived").await;
    let before = transcript(&db).await;
    assert_eq!(hot_rows(&db).await, [8, 1, 1, 1]);

    let tallies = archive_for_test(&db).await;
    assert_eq!(tallies[0].marked, 1, "{tallies:?}");
    assert_eq!(tallies[0].events, 0, "nothing drains inside the grace");
    assert_eq!(tallies[1].drained, 1, "{tallies:?}");
    assert_eq!(
        (
            tallies[1].events,
            tallies[1].event_vibes,
            tallies[1].event_read_tokens
        ),
        (8, 1, 1)
    );
    assert!(passed(&tallies).is_empty(), "{tallies:?}");

    assert_eq!(hot_rows(&db).await, [0, 0, 0, 1]);
    assert_eq!(
        transcript(&db).await,
        before,
        "every read answers from the pack"
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM turn_embeddings").await, 1);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM history_tier WHERE evicted_at IS NOT NULL AND hot_drained_at IS NOT NULL").await,
        1
    );
    assert_eq!(
        db.query_all(
            "SELECT run_id, event_rows, last_event_at FROM history_tier_runs ORDER BY run_id",
            (),
            |row| Ok((row.text(0)?, row.i64(1)?, row.i64(2)?)),
        )
        .await
        .unwrap(),
        vec![("run-1".to_string(), 6, 13), ("run-2".to_string(), 2, 20)]
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM search_outbox WHERE source_table = 'events' AND op = 'delete'"
        )
        .await,
        0
    );
}

#[tokio::test]
async fn an_unpacked_execution_is_never_archived() {
    let (_temp, db) = fixture_db("unpacked").await;
    seed_fixture_execution(&db, "unpacked").await;
    resolve_fixture_issue(&db, 1).await;
    let _ = db.set_private_content_store(std::sync::Arc::new(
        crate::storage::content_store::InMemoryContentStore::new(),
    ));
    archive_for_test(&db).await;
    assert_eq!(hot_rows(&db).await, [8, 1, 1, 1]);
}

#[tokio::test]
async fn a_pack_missing_from_the_archive_is_never_archived() {
    let (_temp, db) = packed_and_resolved("missing").await;
    db.execute(
        "UPDATE history_tier SET content_hash = ?1",
        ("f".repeat(64),),
    )
    .await
    .unwrap();
    let tallies = archive_for_test(&db).await;
    assert_eq!(hot_rows(&db).await, [8, 1, 1, 1]);
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM history_tier WHERE evicted_at IS NOT NULL"
        )
        .await,
        0
    );
    assert!(
        passed(&tallies)
            .iter()
            .any(|note| note.contains("missing from the archive")),
        "{tallies:?}"
    );
}

#[tokio::test]
async fn a_pack_that_does_not_open_or_verify_is_never_archived() {
    let (_temp, db) = packed_and_resolved("corrupt").await;
    let garbage = b"CAIRNHP\x01 not a pack at all, though it starts like one".to_vec();
    let hash = content_hash(&garbage);
    db.content_store()
        .unwrap()
        .put(&hash, &garbage)
        .await
        .unwrap();
    db.execute("UPDATE history_tier SET content_hash = ?1", (hash,))
        .await
        .unwrap();
    let tallies = archive_for_test(&db).await;
    assert_eq!(hot_rows(&db).await, [8, 1, 1, 1]);
    assert!(
        passed(&tallies)
            .iter()
            .any(|note| note.contains("pack does not")),
        "{tallies:?}"
    );
}

#[tokio::test]
async fn a_hot_row_the_pack_does_not_hold_keeps_the_whole_scope_hot() {
    let (_temp, db) = packed_and_resolved("newer").await;
    crate::storage::history_pack::testing::insert_event(
        &db,
        "newer-late",
        "run-1",
        "sess-1",
        Some("turn-1"),
        9,
        14,
    )
    .await;
    let tallies = archive_for_test(&db).await;
    assert_eq!(hot_rows(&db).await, [9, 1, 1, 1]);
    assert!(
        passed(&tallies)
            .iter()
            .any(|note| note.contains("not in the pack")),
        "{tallies:?}"
    );
}

#[tokio::test]
async fn a_reopened_issue_a_live_run_or_a_held_pack_keeps_the_scope_hot() {
    for (name, change, why) in [
        ("reopened", "UPDATE issues SET status = 'open'", "reopened"),
        (
            "resolved-again",
            "UPDATE issues SET completed_at = 50",
            "resolved again",
        ),
        (
            "live",
            "UPDATE runs SET status = 'live' WHERE id = 'run-2'",
            "still open",
        ),
        (
            "pending-wait",
            "INSERT INTO agent_waits (id, job_id, run_id, session_id, predecessor_turn_id,
                 tool_use_id, condition_json, state, created_at)
             VALUES ('w', 'job-1', 'run-1', 'sess-1', 'turn-1', 'tool-1', '{}', 'pending', 1)",
            "still open",
        ),
        (
            "resolving-wait",
            "INSERT INTO agent_waits (id, job_id, run_id, session_id, predecessor_turn_id,
                 tool_use_id, condition_json, state, created_at)
             VALUES ('w', 'job-1', 'run-1', 'sess-1', 'turn-1', 'tool-1', '{}', 'resolving', 1)",
            "still open",
        ),
        (
            "held",
            "UPDATE history_tier SET reconstruction_unverified = 2",
            "recorded sha",
        ),
        (
            "unknown",
            "UPDATE history_tier SET reconstruction_unverified = NULL",
            "not recorded",
        ),
    ] {
        let (_temp, db) = packed_and_resolved(name).await;
        db.execute_script(change).await.unwrap();
        let tallies = archive_for_test(&db).await;
        assert_eq!(hot_rows(&db).await, [8, 1, 1, 1], "{name}");
        assert!(
            passed(&tallies).iter().any(|note| note.contains(why)),
            "{name}: {tallies:?}"
        );
    }
}

#[tokio::test]
async fn an_owed_call_settlement_keeps_the_scope_hot_until_it_clears() {
    let (_temp, db) = packed_and_resolved("owed-calls").await;
    db.execute_script(
        "INSERT INTO resolution_cleanups(kind, subject_id, run_id, resolution, recorded_at)
         VALUES ('calls', 'turn-1', 'run-1', 'merged', 1)",
    )
    .await
    .unwrap();
    let tallies = archive_for_test(&db).await;
    assert_eq!(hot_rows(&db).await, [8, 1, 1, 1]);
    assert!(
        passed(&tallies)
            .iter()
            .any(|note| note.contains("call settlement")),
        "{tallies:?}"
    );
    let hash = db
        .query_one("SELECT content_hash FROM history_tier", (), |row| {
            row.text(0)
        })
        .await
        .unwrap();
    let marked = db
        .execute(MARK_SQL, ("exec-1", hash, ARCHIVE_NOW))
        .await
        .unwrap();
    assert_eq!(marked, 0, "the marking write re-checks the settlement");

    db.execute("DELETE FROM resolution_cleanups", ())
        .await
        .unwrap();
    archive_for_test(&db).await;
    assert_eq!(hot_rows(&db).await, [0, 0, 0, 1]);
}

#[tokio::test]
async fn a_narrowed_window_archives_sooner() {
    let (_temp, db) = packed_and_resolved("window").await;
    let now = 1 + 10 * DAY;
    archive_at(&db, now, 30 * DAY).await;
    assert_eq!(hot_rows(&db).await, [8, 1, 1, 1]);
    archive_at(&db, now, super::super::budget::FLOOR_SECS).await;
    assert_eq!(hot_rows(&db).await, [0, 0, 0, 1]);
}

#[tokio::test]
async fn an_evicted_scope_left_mid_drain_is_finished_by_a_later_pass() {
    let (_temp, db) = packed_and_resolved("resume").await;
    let mut walk = PackedWalk::default();
    let cutoff = ARCHIVE_NOW - 30 * DAY;
    while !page(&db, ARCHIVE_NOW, cutoff, &mut walk)
        .await
        .unwrap()
        .done
    {}
    let later = ARCHIVE_NOW + DRAIN_GRACE_SECS + 1;
    let mut walk = PackedWalk::default();
    let mut deleted = 0;
    while deleted == 0 {
        deleted = page(&db, later, cutoff, &mut walk).await.unwrap().rows;
    }
    assert!(hot_rows(&db).await[0] < 8);
    let mut walk = PackedWalk::default();
    while !page(&db, later, i64::MIN, &mut walk).await.unwrap().done {}
    assert_eq!(hot_rows(&db).await, [0, 0, 0, 1]);
    assert_eq!(walk.tally.drained, 1);
}

#[tokio::test]
async fn the_walk_and_drain_statements_seek() {
    let (_temp, db) = fixture_db("plans").await;
    for (sql, binds, using) in [
        (UNDRAINED_WALK, 3, "idx_history_tier_undrained"),
        (RUN_ROWIDS, 1, "idx_events_run_"),
        (RUN_PAGE, 2, "idx_events_run_id"),
    ] {
        let plan: Vec<String> = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {sql}"),
                vec![turso::Value::Integer(1); binds],
                |row| row.text(3),
            )
            .await
            .unwrap();
        assert!(
            plan.iter().any(|line| line.contains(using)),
            "{sql}: {plan:#?}"
        );
        assert!(
            !plan.iter().any(|line| line.starts_with("SCAN")),
            "{sql}: {plan:#?}"
        );
    }
}
