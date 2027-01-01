use cairn_core::execution::delegation::runtime::common::testing::resolve_delegated_wait_anchor;
use cairn_core_base::storage::LocalDb;

async fn migrated_db() -> LocalDb {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.keep().join("anchor-test.db"))
        .await
        .unwrap();
    db
}

async fn insert_turn(
    db: &LocalDb,
    id: &str,
    seq: i64,
    state: &str,
    start_reason: &str,
    predecessor: Option<&str>,
) {
    let id = id.to_string();
    let state = state.to_string();
    let start_reason = start_reason.to_string();
    let predecessor = predecessor.map(str::to_string);
    db.write(move |conn| {
        let id = id.clone();
        let state = state.clone();
        let start_reason = start_reason.clone();
        let predecessor = predecessor.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO turns(id, session_id, sequence, state, start_reason, \
                 predecessor_id, created_at, updated_at) \
                 VALUES (?1, 'sess', ?2, ?3, ?4, ?5, 0, 0)",
                (
                    id.as_str(),
                    seq,
                    state.as_str(),
                    start_reason.as_str(),
                    predecessor.as_deref(),
                ),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn anchor_of_executing_turn_is_itself() {
    let db = migrated_db().await;
    insert_turn(&db, "T1", 1, "running", "initial", None).await;
    assert_eq!(
        resolve_delegated_wait_anchor(&db, "T1").await.as_deref(),
        Some("T1")
    );
}

#[tokio::test]
async fn anchor_collapses_existing_chain() {
    let db = migrated_db().await;
    insert_turn(&db, "T1", 1, "yielded", "initial", None).await;
    insert_turn(&db, "S1", 2, "pending", "dependency_unblock", Some("T1")).await;
    insert_turn(&db, "S2", 3, "pending", "dependency_unblock", Some("S1")).await;
    assert_eq!(
        resolve_delegated_wait_anchor(&db, "S2").await.as_deref(),
        Some("T1")
    );
}
