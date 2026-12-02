//! Durable effect outbox for crash-safe DAG advancement.
//!
//! Provides functions to drain pending outbox entries and mark them as
//! done/failed. Done entries are deleted a day later by the retention evictor
//! (`storage::retention`, rule `DoneOutbox`).

use std::future::Future;
use std::sync::Arc;

use crate::storage::{DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::params;

/// A pending outbox entry ready for processing.
#[derive(Debug, Clone)]
pub struct OutboxEntry {
    pub id: String,
    pub kind: String,
    pub dedupe_key: String,
    pub payload_json: String,
}

pub async fn drain_pending_async(db: &LocalDb) -> DbResult<Vec<OutboxEntry>> {
    db.write(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, kind, dedupe_key, payload_json
                     FROM effect_outbox
                     WHERE state = 'pending'
                     ORDER BY created_at ASC",
                    (),
                )
                .await?;

            let mut entries = Vec::new();
            while let Some(row) = rows.next().await? {
                entries.push(OutboxEntry {
                    id: row.text(0)?,
                    kind: row.text(1)?,
                    dedupe_key: row.text(2)?,
                    payload_json: row.text(3)?,
                });
            }

            if entries.is_empty() {
                return Ok(entries);
            }

            let now = chrono::Utc::now().timestamp() as i32;
            for entry in &entries {
                conn.execute(
                    "UPDATE effect_outbox
                     SET state = 'running',
                         attempts = attempts + 1,
                         updated_at = ?1
                     WHERE id = ?2",
                    params![now, entry.id.as_str()],
                )
                .await?;
            }

            Ok(entries)
        })
    })
    .await
}

/// Mark an outbox entry as successfully processed.
pub fn mark_done(db: Arc<LocalDb>, id: &str) {
    let id = id.to_string();
    if let Err(error) =
        block_on_outbox_db(
            async move { mark_done_async(&db, &id).await.map_err(|e| e.to_string()) },
        )
    {
        log::warn!("Failed to mark outbox entry done: {}", error);
    }
}

async fn mark_done_async(db: &LocalDb, id: &str) -> DbResult<()> {
    db.write(|conn| {
        let id = id.to_string();
        Box::pin(async move { mark_done_conn(conn, &id).await })
    })
    .await
}

async fn mark_done_conn(conn: &TrackedConnection, id: &str) -> DbResult<()> {
    let now = chrono::Utc::now().timestamp() as i32;
    conn.execute(
        "UPDATE effect_outbox
         SET state = 'done',
             updated_at = ?1
         WHERE id = ?2",
        params![now, id],
    )
    .await?;
    Ok(())
}

/// Mark an outbox entry as failed with an error message.
pub fn mark_failed(db: Arc<LocalDb>, id: &str, error: &str) {
    let id = id.to_string();
    let error = error.to_string();
    if let Err(mark_error) = block_on_outbox_db(async move {
        mark_failed_async(&db, &id, &error)
            .await
            .map_err(|e| e.to_string())
    }) {
        log::warn!("Failed to mark outbox entry failed: {}", mark_error);
    }
}

pub async fn mark_failed_async(db: &LocalDb, id: &str, error: &str) -> DbResult<()> {
    db.write(|conn| {
        let id = id.to_string();
        let error = error.to_string();
        Box::pin(async move { mark_failed_conn(conn, &id, &error).await })
    })
    .await
}

async fn mark_failed_conn(conn: &TrackedConnection, id: &str, error: &str) -> DbResult<()> {
    let now = chrono::Utc::now().timestamp() as i32;
    conn.execute(
        "UPDATE effect_outbox
         SET state = 'failed',
             last_error = ?1,
             updated_at = ?2
         WHERE id = ?3",
        params![error, now, id],
    )
    .await?;
    Ok(())
}

/// Record a failed chain's outstanding rows before its in-session retry.
/// The deadline is Unix seconds; ordinary pending rows retain a NULL deadline.
pub async fn schedule_retry_async(
    db: &LocalDb,
    ids: &[String],
    error: &str,
    retry_at: i64,
) -> DbResult<()> {
    db.write(|conn| {
        let ids = ids.to_vec();
        let error = error.to_string();
        Box::pin(async move {
            let now = chrono::Utc::now().timestamp();
            for id in ids {
                conn.execute(
                    "UPDATE effect_outbox
                     SET state = 'pending', attempts = attempts + 1,
                         last_error = ?1, retry_at = ?2, updated_at = ?3
                     WHERE id = ?4 AND state IN ('pending', 'running')",
                    params![error.as_str(), retry_at, now, id.as_str()],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
}

/// Persist restart debt for a failed chain that had no outbox row.
/// A fresh row avoids borrowing an advance parked on a reservation.
pub async fn ensure_retry_row_async(
    db: &LocalDb,
    execution_id: &str,
    error: &str,
    retry_at: i64,
) -> DbResult<String> {
    db.write(|conn| {
        let execution_id = execution_id.to_string();
        let error = error.to_string();
        Box::pin(async move {
            let now = chrono::Utc::now().timestamp();
            let id = format!("eob-{}", uuid::Uuid::new_v4());
            conn.execute(
                "INSERT INTO effect_outbox(
                     id, kind, dedupe_key, payload_json, state, attempts,
                     last_error, retry_at, created_at, updated_at
                 ) VALUES (?1, 'advance_dag', ?2, '{}', 'pending', 1, ?3, ?4, ?5, ?5)",
                params![
                    id.as_str(),
                    execution_id.as_str(),
                    error.as_str(),
                    retry_at,
                    now
                ],
            )
            .await?;
            Ok(id)
        })
    })
    .await
}

pub async fn mark_done_by_key_async(db: &LocalDb, kind: &str, dedupe_key: &str) -> DbResult<()> {
    db.write(|conn| {
        let kind = kind.to_string();
        let dedupe_key = dedupe_key.to_string();
        Box::pin(async move {
            let now = chrono::Utc::now().timestamp() as i32;
            conn.execute(
                "UPDATE effect_outbox
                 SET state = 'done',
                     updated_at = ?1
                 WHERE kind = ?2
                   AND dedupe_key = ?3
                   AND state IN ('running', 'pending')",
                params![now, kind.as_str(), dedupe_key.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
}

/// Insert a pending outbox entry with a payload.
pub fn insert_pending_with_payload(
    db: Arc<LocalDb>,
    kind: &str,
    dedupe_key: &str,
    payload_json: &str,
) -> Result<String, String> {
    let kind = kind.to_string();
    let dedupe_key = dedupe_key.to_string();
    let payload_json = payload_json.to_string();
    block_on_outbox_db(async move {
        insert_pending_with_payload_async(&db, &kind, &dedupe_key, &payload_json)
            .await
            .map_err(|e| e.to_string())
    })
}

pub async fn insert_pending_with_payload_async(
    db: &LocalDb,
    kind: &str,
    dedupe_key: &str,
    payload_json: &str,
) -> DbResult<String> {
    db.write(|conn| {
        let kind = kind.to_string();
        let dedupe_key = dedupe_key.to_string();
        let payload_json = payload_json.to_string();
        Box::pin(async move {
            insert_pending_with_payload_conn(conn, &kind, &dedupe_key, &payload_json).await
        })
    })
    .await
}

async fn insert_pending_with_payload_conn(
    conn: &TrackedConnection,
    kind: &str,
    dedupe_key: &str,
    payload_json: &str,
) -> DbResult<String> {
    let now = chrono::Utc::now().timestamp() as i32;
    let id = format!("eob-{}", uuid::Uuid::new_v4());
    conn.execute(
        "INSERT INTO effect_outbox(
             id, kind, dedupe_key, payload_json, state, created_at, updated_at
         )
         VALUES (?1, ?2, ?3, ?4, 'pending', ?5, ?6)",
        params![id.as_str(), kind, dedupe_key, payload_json, now, now],
    )
    .await?;
    Ok(id)
}

pub async fn reset_running_to_pending_async(db: &LocalDb) -> DbResult<usize> {
    db.write(|conn| {
        Box::pin(async move {
            let now = chrono::Utc::now().timestamp() as i32;
            let count = conn
                .execute(
                    "UPDATE effect_outbox
                     SET state = 'pending',
                         updated_at = ?1
                     WHERE state = 'running'",
                    params![now],
                )
                .await?;
            Ok(count as usize)
        })
    })
    .await
}

fn block_on_outbox_db<T, Fut>(future: Fut) -> Result<T, String>
where
    T: Send + 'static,
    Fut: Future<Output = Result<T, String>> + Send + 'static,
{
    crate::storage::run_db_blocking(move || future)
}

#[cfg(test)]
mod tests {
    use super::*;

    use tempfile::{tempdir, TempDir};

    async fn test_db() -> (TempDir, LocalDb) {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("outbox-test.db"))
            .await
            .unwrap();
        (temp, db)
    }

    async fn insert_pending_async(db: &LocalDb, kind: &str, dedupe_key: &str) -> DbResult<String> {
        insert_pending_with_payload_async(db, kind, dedupe_key, "{}").await
    }

    async fn insert_advance_dag(db: &LocalDb, dedupe_key: &str) -> String {
        insert_pending_async(db, "advance_dag", dedupe_key)
            .await
            .unwrap()
    }

    async fn outbox_states(db: &LocalDb, dedupe_key: Option<&str>) -> Vec<(String, String)> {
        db.read(|conn| {
            let dedupe_key = dedupe_key.map(str::to_string);
            Box::pin(async move {
                let mut rows = match dedupe_key {
                    Some(ref key) => {
                        conn.query(
                            "SELECT dedupe_key, state
                             FROM effect_outbox
                             WHERE dedupe_key = ?1
                             ORDER BY dedupe_key ASC, id ASC",
                            params![key.as_str()],
                        )
                        .await?
                    }
                    None => {
                        conn.query(
                            "SELECT dedupe_key, state
                             FROM effect_outbox
                             ORDER BY dedupe_key ASC, id ASC",
                            (),
                        )
                        .await?
                    }
                };
                let mut states = Vec::new();
                while let Some(row) = rows.next().await? {
                    states.push((row.text(0)?, row.text(1)?));
                }
                Ok(states)
            })
        })
        .await
        .unwrap()
    }

    async fn attempts_for(db: &LocalDb, id: &str) -> i64 {
        db.read(|conn| {
            let id = id.to_string();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT attempts FROM effect_outbox WHERE id = ?1",
                        params![id.as_str()],
                    )
                    .await?;
                let row = rows.next().await?.unwrap();
                row.i64(0)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn test_insert_and_drain() {
        let (_temp, db) = test_db().await;

        insert_advance_dag(&db, "exec-1").await;
        insert_advance_dag(&db, "exec-2").await;

        let entries = drain_pending_async(&db).await.unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].kind, "advance_dag");
        assert_eq!(entries[0].payload_json, "{}");

        let pending = drain_pending_async(&db).await.unwrap();
        assert!(pending.is_empty());
    }

    #[tokio::test]
    async fn test_mark_done() {
        let (_temp, db) = test_db().await;
        insert_advance_dag(&db, "exec-1").await;

        let entries = drain_pending_async(&db).await.unwrap();
        assert_eq!(entries.len(), 1);

        mark_done_async(&db, &entries[0].id).await.unwrap();

        let entries = drain_pending_async(&db).await.unwrap();
        assert!(entries.is_empty());

        let states = outbox_states(&db, None).await;
        assert_eq!(states[0].1, "done");
    }

    #[tokio::test]
    async fn test_mark_failed() {
        let (_temp, db) = test_db().await;
        insert_advance_dag(&db, "exec-1").await;

        let entries = drain_pending_async(&db).await.unwrap();
        schedule_retry_async(&db, &[entries[0].id.clone()], "transient", 123)
            .await
            .unwrap();
        mark_failed_async(&db, &entries[0].id, "something broke")
            .await
            .unwrap();
        schedule_retry_async(&db, &[entries[0].id.clone()], "late retry", 999)
            .await
            .unwrap();
        assert!(drain_pending_async(&db).await.unwrap().is_empty());

        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT state, last_error FROM effect_outbox LIMIT 1", ())
                    .await?;
                let row = rows.next().await?.unwrap();
                assert_eq!(row.text(0)?, "failed");
                assert_eq!(row.opt_text(1)?.as_deref(), Some("something broke"));
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_retry_metadata_and_parked_rows() {
        let (_temp, db) = test_db().await;
        let parked = insert_advance_dag(&db, "exec-1").await;
        let first = ensure_retry_row_async(&db, "exec-1", "first failure", 123)
            .await
            .unwrap();
        let second = ensure_retry_row_async(&db, "exec-2", "second failure", 124)
            .await
            .unwrap();
        assert_ne!(parked, first);

        schedule_retry_async(&db, &[first.clone(), second.clone()], "retry failed", 456)
            .await
            .unwrap();
        schedule_retry_async(&db, &[], "no debt", 999)
            .await
            .unwrap();

        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id, kind, dedupe_key, payload_json, state, attempts,
                                last_error, retry_at FROM effect_outbox ORDER BY id",
                        (),
                    )
                    .await?;
                let mut count = 0;
                while let Some(row) = rows.next().await? {
                    count += 1;
                    assert_eq!(row.text(1)?, "advance_dag");
                    assert_eq!(row.text(3)?, "{}");
                    assert_eq!(row.text(4)?, "pending");
                    if row.text(0)? == parked {
                        assert_eq!(row.i64(5)?, 0);
                        assert_eq!(row.opt_text(6)?, None);
                        assert_eq!(row.opt_i64(7)?, None);
                    } else {
                        assert!(row.text(0)? == first || row.text(0)? == second);
                        assert_eq!(row.i64(5)?, 2);
                        assert_eq!(row.text(6)?, "retry failed");
                        assert_eq!(row.i64(7)?, 456);
                    }
                }
                assert_eq!(count, 3);
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_mark_done_by_key() {
        let (_temp, db) = test_db().await;
        insert_advance_dag(&db, "exec-1").await;
        insert_advance_dag(&db, "exec-1").await;
        insert_advance_dag(&db, "exec-2").await;

        let _ = drain_pending_async(&db).await.unwrap();

        mark_done_by_key_async(&db, "advance_dag", "exec-1")
            .await
            .unwrap();

        let states = outbox_states(&db, None).await;
        let exec1_done = states
            .iter()
            .filter(|(key, _)| key == "exec-1")
            .all(|(_, state)| state == "done");
        assert!(exec1_done);

        let exec2_running = states
            .iter()
            .filter(|(key, _)| key == "exec-2")
            .all(|(_, state)| state == "running");
        assert!(exec2_running);
    }

    #[tokio::test]
    async fn test_reset_running_to_pending() {
        let (_temp, db) = test_db().await;
        insert_advance_dag(&db, "exec-1").await;

        let _ = drain_pending_async(&db).await.unwrap();

        let reset = reset_running_to_pending_async(&db).await.unwrap();
        assert_eq!(reset, 1);

        let entries = drain_pending_async(&db).await.unwrap();
        assert_eq!(entries.len(), 1);
    }

    #[tokio::test]
    async fn test_mark_done_by_key_includes_pending_entries() {
        let (_temp, db) = test_db().await;
        insert_advance_dag(&db, "exec-x").await;
        let _ = drain_pending_async(&db).await.unwrap();
        insert_advance_dag(&db, "exec-x").await;

        mark_done_by_key_async(&db, "advance_dag", "exec-x")
            .await
            .unwrap();

        let states = outbox_states(&db, Some("exec-x")).await;
        assert!(
            states.iter().all(|(_, state)| state == "done"),
            "Both running and pending entries should be marked done, got: {:?}",
            states
        );
    }

    #[tokio::test]
    async fn test_drain_increments_attempts() {
        let (_temp, db) = test_db().await;
        insert_advance_dag(&db, "exec-1").await;

        let entries = drain_pending_async(&db).await.unwrap();
        assert_eq!(attempts_for(&db, &entries[0].id).await, 1);

        reset_running_to_pending_async(&db).await.unwrap();
        let entries = drain_pending_async(&db).await.unwrap();
        assert_eq!(attempts_for(&db, &entries[0].id).await, 2);
    }

    #[tokio::test]
    async fn test_insert_pending_with_payload_round_trips() {
        let (_temp, db) = test_db().await;
        insert_pending_with_payload_async(
            &db,
            "embed_event",
            "event-1",
            r#"{"event_id":"event-1"}"#,
        )
        .await
        .unwrap();

        let entries = drain_pending_async(&db).await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].kind, "embed_event");
        assert_eq!(entries[0].payload_json, r#"{"event_id":"event-1"}"#);
    }
}
