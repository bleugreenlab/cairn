use cairn_core::execution::jobs::turns::*;
use cairn_core::models::TurnStartReason;
use cairn_core::models::TurnState;
use cairn_core_base::storage::migrated_test_db;
use cairn_core_base::storage::LocalDb;
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;
use std::sync::Arc;

async fn seed_job(db: &LocalDb) {
    for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO jobs (id, project_id, status, current_session_id, created_at, updated_at) VALUES ('j','p','running','s',1,1)",
            "INSERT INTO sessions (id, job_id, backend, status, created_at, updated_at) VALUES ('s','j','codex','open',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
}

async fn insert_turn(
    db: &LocalDb,
    id: &str,
    predecessor: Option<&str>,
    reason: TurnStartReason,
    state: TurnState,
) {
    let id = id.to_string();
    let predecessor = predecessor.map(str::to_string);
    db.write(|conn| {
        let id = id.clone();
        let predecessor = predecessor.clone();
        let reason = reason.clone();
        let state = state.clone();
        Box::pin(async move {
            create_turn_conn(conn, &id, "s", "j", predecessor.as_deref(), reason).await?;
            conn.execute(
                "UPDATE turns SET state = ?1, ended_at = 2, updated_at = 2 WHERE id = ?2",
                params![state.to_string(), id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn consecutive_retries_count_and_manual_turn_resets_budget() {
    let db = migrated_test_db("capacity-retry-count").await;
    seed_job(&db).await;
    insert_turn(
        &db,
        "t0",
        None,
        TurnStartReason::Initial,
        TurnState::Interrupted,
    )
    .await;
    insert_turn(
        &db,
        "t1",
        Some("t0"),
        TurnStartReason::Retry,
        TurnState::Interrupted,
    )
    .await;
    insert_turn(
        &db,
        "t2",
        Some("t1"),
        TurnStartReason::Retry,
        TurnState::Interrupted,
    )
    .await;
    insert_turn(
        &db,
        "t3",
        Some("t2"),
        TurnStartReason::Retry,
        TurnState::Interrupted,
    )
    .await;

    let count = db
        .read(|conn| Box::pin(async move { consecutive_retry_turn_count_conn(conn, "t3").await }))
        .await
        .unwrap();
    assert_eq!(count, 3);

    insert_turn(
        &db,
        "t4",
        Some("t3"),
        TurnStartReason::FollowUp,
        TurnState::Interrupted,
    )
    .await;
    let reset = db
        .read(|conn| Box::pin(async move { consecutive_retry_turn_count_conn(conn, "t4").await }))
        .await
        .unwrap();
    assert_eq!(reset, 0);
}

#[tokio::test(flavor = "current_thread")]
async fn retry_claim_is_single_and_fails_closed_when_head_changes() {
    let db = migrated_test_db("capacity-retry-claim").await;
    seed_job(&db).await;
    insert_turn(
        &db,
        "t0",
        None,
        TurnStartReason::Initial,
        TurnState::Interrupted,
    )
    .await;

    let first = db
        .write(|conn| {
            Box::pin(async move {
                claim_retry_successor_if_head_matches_conn(conn, "j", "s", "t0").await
            })
        })
        .await
        .unwrap();
    assert!(first.is_some());
    let second = db
        .write(|conn| {
            Box::pin(async move {
                claim_retry_successor_if_head_matches_conn(conn, "j", "s", "t0").await
            })
        })
        .await
        .unwrap();
    assert_eq!(second, None);

    let retry_id = first.unwrap();
    let actual = db
        .read(|conn| {
            let retry_id = retry_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT predecessor_id, state, start_reason FROM turns WHERE id = ?1",
                        (retry_id.as_str(),),
                    )
                    .await?;
                let row = rows.next().await?.expect("retry row");
                Ok((row.text(0)?, row.text(1)?, row.text(2)?))
            })
        })
        .await
        .unwrap();
    assert_eq!(
        actual,
        ("t0".to_string(), "pending".to_string(), "retry".to_string())
    );
}

#[tokio::test(flavor = "current_thread")]
async fn manual_continue_reclassifies_pending_retry_and_resets_budget() {
    let db = migrated_test_db("capacity-retry-manual-reset").await;
    seed_job(&db).await;
    insert_turn(
        &db,
        "t0",
        None,
        TurnStartReason::Initial,
        TurnState::Interrupted,
    )
    .await;
    let retry_id = db
        .write(|conn| {
            Box::pin(async move {
                claim_retry_successor_if_head_matches_conn(conn, "j", "s", "t0").await
            })
        })
        .await
        .unwrap()
        .unwrap();
    let retry_for_update = retry_id.clone();
    assert!(db
        .write(|conn| {
            let retry_id = retry_for_update.clone();
            Box::pin(async move { supersede_pending_retry_conn(conn, &retry_id).await })
        })
        .await
        .unwrap());

    let (reason, count) = db
        .read(|conn| {
            let retry_id = retry_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT start_reason FROM turns WHERE id = ?1",
                        (retry_id.as_str(),),
                    )
                    .await?;
                let reason = rows.next().await?.expect("retry row").text(0)?;
                let count = consecutive_retry_turn_count_conn(conn, &retry_id).await?;
                Ok((reason, count))
            })
        })
        .await
        .unwrap();
    assert_eq!(reason, "follow_up");
    assert_eq!(count, 0);
    assert!(!pending_retry_head_matches(Arc::new(db), "j", &retry_id).unwrap());
}

#[tokio::test(flavor = "current_thread")]
async fn manual_supersession_after_retry_read_prevents_automatic_start() {
    let db = migrated_test_db("capacity-retry-reservation-race").await;
    seed_job(&db).await;
    db.execute(
        "INSERT INTO runs (id, job_id, project_id, status, created_at, updated_at)
             VALUES ('r-auto', 'j', 'p', 'starting', 1, 1)",
        (),
    )
    .await
    .unwrap();
    insert_turn(
        &db,
        "t0",
        None,
        TurnStartReason::Initial,
        TurnState::Interrupted,
    )
    .await;
    let retry_id = db
        .write(|conn| {
            Box::pin(async move {
                claim_retry_successor_if_head_matches_conn(conn, "j", "s", "t0").await
            })
        })
        .await
        .unwrap()
        .unwrap();

    let retry_was_pending = db
        .read(|conn| {
            let retry_id = retry_id.clone();
            Box::pin(async move {
                let Some(head) = get_head_turn_conn(conn, "j").await? else {
                    return Ok(false);
                };
                Ok(head.id == retry_id && head.state == TurnState::Pending)
            })
        })
        .await
        .unwrap();
    assert!(retry_was_pending);
    let manual_id = retry_id.clone();
    assert!(db
        .write(|conn| {
            let retry_id = manual_id.clone();
            Box::pin(async move { supersede_pending_retry_conn(conn, &retry_id).await })
        })
        .await
        .unwrap());
    let automatic_id = retry_id.clone();
    assert!(!db
        .write(|conn| {
            let retry_id = automatic_id.clone();
            Box::pin(async move { claim_retry_turn_start_conn(conn, &retry_id, "r-auto").await })
        })
        .await
        .unwrap());

    db.execute(
        "UPDATE turns SET state = 'pending', start_reason = 'retry', run_id = NULL WHERE id = ?1",
        (retry_id.as_str(),),
    )
    .await
    .unwrap();
    let automatic_id = retry_id.clone();
    assert!(db
        .write(|conn| {
            let retry_id = automatic_id.clone();
            Box::pin(async move { claim_retry_turn_start_conn(conn, &retry_id, "r-auto").await })
        })
        .await
        .unwrap());
    let manual_id = retry_id.clone();
    assert!(!db
        .write(|conn| {
            let retry_id = manual_id.clone();
            Box::pin(async move { supersede_pending_retry_conn(conn, &retry_id).await })
        })
        .await
        .unwrap());
}

#[tokio::test(flavor = "current_thread")]
async fn reserved_retry_can_be_abandoned_to_interrupted() {
    let db = migrated_test_db("capacity-retry-abandon-running").await;
    seed_job(&db).await;
    db.execute(
        "INSERT INTO runs (id, job_id, project_id, status, created_at, updated_at)
             VALUES ('r-auto', 'j', 'p', 'starting', 1, 1)",
        (),
    )
    .await
    .unwrap();
    insert_turn(
        &db,
        "t0",
        None,
        TurnStartReason::Initial,
        TurnState::Interrupted,
    )
    .await;
    let retry_id = db
        .write(|conn| {
            Box::pin(async move {
                claim_retry_successor_if_head_matches_conn(conn, "j", "s", "t0").await
            })
        })
        .await
        .unwrap()
        .unwrap();
    let reserved_id = retry_id.clone();
    assert!(db
        .write(|conn| {
            let retry_id = reserved_id.clone();
            Box::pin(async move { claim_retry_turn_start_conn(conn, &retry_id, "r-auto").await })
        })
        .await
        .unwrap());
    let retry_arc = Arc::new(db);
    assert!(abandon_pending_retry_if_head_matches(retry_arc.clone(), "j", &retry_id,).unwrap());
    let state = retry_arc
        .read(|conn| {
            let retry_id = retry_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT state FROM turns WHERE id = ?1",
                        (retry_id.as_str(),),
                    )
                    .await?;
                rows.next().await?.expect("retry row").text(0)
            })
        })
        .await
        .unwrap();
    assert_eq!(state, "interrupted");
}

#[tokio::test(flavor = "current_thread")]
async fn non_terminal_head_cannot_be_claimed() {
    let db = migrated_test_db("capacity-retry-nonterminal").await;
    seed_job(&db).await;
    insert_turn(
        &db,
        "t0",
        None,
        TurnStartReason::Initial,
        TurnState::Running,
    )
    .await;
    let claimed = db
        .write(|conn| {
            Box::pin(async move {
                claim_retry_successor_if_head_matches_conn(conn, "j", "s", "t0").await
            })
        })
        .await
        .unwrap();
    assert_eq!(claimed, None);
}
