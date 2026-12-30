use cairn_core::internal::backends::conversation_retention::*;
use cairn_core_base::storage::LocalDb;
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;
use cairn_db::turso::Value;
use cairn_domain::conversation_retention::*;
use std::sync::Arc;

const A: &str = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
const B: &str = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
const C: &str = "cccccccc-cccc-4ccc-8ccc-cccccccccccc";
const D: &str = "dddddddd-dddd-4ddd-8ddd-dddddddddddd";
const E: &str = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee";
const NOW: i64 = 1_800_000_000;

#[allow(clippy::too_many_arguments)]
async fn session(
    db: &LocalDb,
    id: &str,
    status: &str,
    reason: Option<&str>,
    closed_at: Option<i64>,
    backend_id: Option<&str>,
    parent: Option<&str>,
) {
    db.execute(
        "INSERT INTO sessions (id, chat_id, backend, status, terminal_reason, created_at,
                                   updated_at, closed_at, backend_id, parent_session_id)
             VALUES (?1, 'chat-1', 'claude', ?2, ?3, 1, 1, ?4, ?5, ?6)",
        params![id, status, reason, closed_at, backend_id, parent],
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn the_lookup_finds_confirmed_and_unconfirmed_sessions_and_live_children() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("claude-retention-facts").await);
    session(
        &db,
        "s-a",
        "closed",
        Some("rotated_reseed"),
        Some(NOW),
        Some(A),
        None,
    )
    .await;
    session(
        &db,
        "s-a-child",
        "closed",
        Some("superseded"),
        Some(NOW),
        None,
        Some("s-a"),
    )
    .await;
    session(
        &db,
        "s-b",
        "closed",
        Some("issue_merged"),
        Some(NOW),
        Some(B),
        None,
    )
    .await;
    session(&db, "s-b-child", "open", None, None, None, Some("s-b")).await;
    session(&db, C, "open", None, None, None, None).await;
    session(
        &db,
        "s-d1",
        "closed",
        Some("rotated_reseed"),
        Some(NOW),
        Some(D),
        None,
    )
    .await;
    session(&db, "s-d2", "open", None, None, Some(D), None).await;

    let ids: Vec<String> = [A, B, C, D, E].iter().map(|id| id.to_string()).collect();
    let facts = facts_across(std::slice::from_ref(&db), &ids).await.unwrap();

    assert_eq!(
        facts[A],
        [SessionFacts {
            status: "closed".into(),
            terminal_reason: Some("rotated_reseed".into()),
            reopenable: false,
            closed_at: Some(NOW),
            has_live_run: false,
            has_unlaunched_child: false,
        }]
    );
    assert!(facts[B][0].reopenable && facts[B][0].has_unlaunched_child);
    assert_eq!(facts[C][0].status, "open");
    assert_eq!(facts[D].len(), 2);
    assert!(!facts.contains_key(E));

    let now = NOW + 30 * 24 * 60 * 60;
    assert_eq!(
        verdict(&facts[A], now, now),
        Verdict::Delete(DeleteReason::Rotation(Some("rotated_reseed".into())))
    );
    assert_eq!(
        verdict(&facts[B], now, now),
        Verdict::Keep(Keep::PendingFork)
    );
    assert_eq!(verdict(&facts[C], now, now), Verdict::Keep(Keep::Open));
    assert_eq!(verdict(&facts[D], now, now), Verdict::Keep(Keep::Open));
}

#[tokio::test]
async fn a_database_that_cannot_be_read_fails_the_whole_lookup() {
    let good = Arc::new(cairn_core_base::storage::migrated_test_db("claude-retention-good").await);
    session(
        &good,
        "s-a",
        "closed",
        Some("superseded"),
        Some(NOW),
        Some(A),
        None,
    )
    .await;
    let dir = tempfile::tempdir().unwrap();
    let unmigrated = Arc::new(
        LocalDb::open_unsynced_for_test(dir.path().join("unmigrated.db"))
            .await
            .unwrap(),
    );
    assert!(facts_across(&[good, unmigrated], &[A.to_string()])
        .await
        .is_err());
}

#[tokio::test]
async fn the_lookup_seeks_every_table_it_reads() {
    let db = cairn_core_base::storage::migrated_test_db("claude-retention-plan").await;
    let sql = format!("EXPLAIN QUERY PLAN {}", facts_sql(3));
    let plan = db
        .read(move |conn| {
            Box::pin(async move {
                let bound = vec![Value::Text("x".into()); 3];
                let mut rows = conn.query(&sql, bound).await?;
                let mut plan = Vec::new();
                while let Some(row) = rows.next().await? {
                    plan.push(row.text(3)?);
                }
                Ok(plan)
            })
        })
        .await
        .unwrap();
    for index in [
        "idx_sessions_backend_id",
        "idx_sessions_parent_session_id",
        "idx_runs_session_id_created_at",
    ] {
        assert!(
            plan.iter().any(|line| line.contains(index)),
            "expected {index}: {plan:#?}"
        );
    }
    assert!(
        !plan.iter().any(|line| line.starts_with("SCAN")),
        "the lookup scans: {plan:#?}"
    );
}
