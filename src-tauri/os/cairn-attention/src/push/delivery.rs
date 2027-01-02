use cairn_db::turso::params;

use crate::storage::{DbResult, LocalDb, RowExt};

use super::model::PushReceipt;

pub async fn stamp_delivered(db: &LocalDb, push_ids: &[String], event_id: &str) -> DbResult<usize> {
    if push_ids.is_empty() {
        return Ok(0);
    }
    let push_ids: Vec<String> = push_ids.to_vec();
    let event_id = event_id.to_string();
    db.write(|conn| {
        let push_ids = push_ids.clone();
        let event_id = event_id.clone();
        Box::pin(async move {
            let receipts = current_receipts_conn(conn, &push_ids).await?;
            stamp_delivered_conn(conn, &receipts, &event_id).await
        })
    })
    .await
}

pub async fn current_receipts_conn(
    conn: &cairn_db::storage::TrackedConnection,
    push_ids: &[String],
) -> DbResult<Vec<PushReceipt>> {
    let mut receipts = Vec::with_capacity(push_ids.len());
    for id in push_ids {
        let mut rows = conn
            .query(
                "SELECT generation FROM attention_pushes WHERE id=?1",
                params![id.as_str()],
            )
            .await?;
        if let Some(row) = rows.next().await? {
            receipts.push(PushReceipt {
                id: id.clone(),
                generation: row.i64(0)?,
            });
        }
    }
    Ok(receipts)
}

// WHY: call this inside the carrying event's own write; a stamp committed apart
// from its event either drops the wake or double-injects it.
pub async fn stamp_delivered_conn(
    conn: &cairn_db::storage::TrackedConnection,
    receipts: &[PushReceipt],
    event_id: &str,
) -> DbResult<usize> {
    let mut stamped = 0usize;
    for receipt in receipts {
        let affected = conn
            .execute(
                "UPDATE attention_pushes SET delivered_event_id=?1
                 WHERE id=?2 AND generation=?3
                   AND delivered_event_id IS NULL AND retired_at IS NULL",
                params![event_id, receipt.id.as_str(), receipt.generation],
            )
            .await?;
        stamped += affected as usize;
    }
    Ok(stamped)
}

pub async fn revert_delivery(db: &LocalDb, carrying_event_id: &str) -> DbResult<usize> {
    let event_id = carrying_event_id.to_string();
    db.write(|conn| {
        let event_id = event_id.clone();
        Box::pin(async move {
            let restored =
                return_to_pending_conn(conn, "delivered_event_id = ?1", event_id.as_str()).await?;
            let previous =
                cairn_db::storage::skyline_watermarks::snapshot_event(conn, &event_id).await?;
            let _ =
                cairn_db::stored_status::threads::thread_event_deleting(conn, &event_id).await?;
            // WHY: the never-sent event's revision-0 operator_deliveries row is
            // deleted so a retry of the same source can mint a new carrying event.
            conn.execute(
                "DELETE FROM operator_deliveries WHERE event_id = ?1 AND current_revision = 0",
                params![event_id.as_str()],
            )
            .await?;
            let removed = conn
                .execute("DELETE FROM events WHERE id=?1", params![event_id.as_str()])
                .await?;
            if removed > 0 {
                if let Some(previous) = previous {
                    cairn_db::storage::skyline_watermarks::record_event_delete(conn, &previous)
                        .await?;
                }
            }
            Ok(restored)
        })
    })
    .await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnDelivery {
    NeverSent,
    Unknown,
}

pub async fn revert_turn_deliveries_conn(
    conn: &cairn_db::storage::TrackedConnection,
    turn_id: &str,
    delivery: TurnDelivery,
) -> DbResult<usize> {
    if delivery == TurnDelivery::Unknown && turn_run_went_live(conn, turn_id).await? {
        return Ok(0);
    }
    let restored = return_to_pending_conn(
        conn,
        "delivered_event_id IN (
           SELECT id FROM events WHERE turn_id = ?1 AND event_type IN ('attention:briefing', 'attention:delivery')
         )",
        turn_id,
    )
    .await?;
    let mut restored = restored;
    let mut snapshots = Vec::new();
    {
        let mut rows = conn
            .query(
                "SELECT id, CASE WHEN json_extract(data, '$.raw.continuation_queue_claim') = 1
                                 THEN json_extract(data, '$.queuedMessageId') END,
                            CASE WHEN event_type = 'system:message'
                                      AND json_extract(data, '$.raw.continuation_queue_claim') = 1
                                 THEN json_extract(data, '$.raw.side_channel_notice_id') END
                   FROM events WHERE turn_id = ?1 AND (
                       event_type IN ('attention:briefing', 'attention:delivery')
                       OR json_extract(data, '$.raw.continuation_queue_claim') = 1
                   )",
                params![turn_id],
            )
            .await?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next().await? {
            ids.push((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?));
        }
        drop(rows);
        for (id, queued_id, notice_id) in ids {
            announce_reverted_event_conn(conn, &id).await?;
            if let Some(notice_id) = notice_id {
                restored += return_side_channel_claim_conn(conn, turn_id, &notice_id).await?;
            }
            if let Some(queued_id) = queued_id {
                restored += conn
                    .execute(
                        "UPDATE queued_messages SET delivered_at = NULL
                           WHERE id = ?1 AND delivered_at IS NOT NULL
                             AND job_id = (SELECT job_id FROM turns WHERE id = ?2)",
                        params![queued_id, turn_id],
                    )
                    .await? as usize;
            }
            conn.execute(
                "DELETE FROM operator_deliveries WHERE event_id = ?1 AND current_revision = 0",
                params![id.as_str()],
            )
            .await?;
            let _ = cairn_db::stored_status::threads::thread_event_deleting(conn, &id).await?;
            if let Some(snapshot) =
                cairn_db::storage::skyline_watermarks::snapshot_event(conn, &id).await?
            {
                snapshots.push(snapshot);
            }
            conn.execute("DELETE FROM events WHERE id = ?1", params![id.as_str()])
                .await?;
        }
    }
    for snapshot in snapshots {
        cairn_db::storage::skyline_watermarks::record_event_delete(conn, &snapshot).await?;
    }
    Ok(restored)
}

async fn announce_reverted_event_conn(
    conn: &cairn_db::storage::TrackedConnection,
    event_id: &str,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT e.run_id, e.session_id, r.issue_id, j.thread_id, r.job_id,
                    COALESCE(r.project_id, j.project_id)
             FROM events e JOIN runs r ON r.id = e.run_id
             LEFT JOIN jobs j ON j.id = r.job_id WHERE e.id = ?1",
            params![event_id],
        )
        .await?;
    if let Some(row) = rows.next().await? {
        let scope = cairn_db::changes::EventRunScope {
            issue_id: row.opt_text(2)?,
            thread_id: row.opt_text(3)?,
            job_id: row.opt_text(4)?,
            project_id: row.opt_text(5)?,
        };
        conn.db_change_on_commit(cairn_db::changes::event_db_change_scoped(
            &row.text(0)?,
            row.opt_text(1)?.as_deref(),
            &scope,
            "delete",
        ));
    }
    Ok(())
}

pub async fn return_side_channel_claim_conn(
    conn: &cairn_db::storage::TrackedConnection,
    turn_id: &str,
    notice_id: &str,
) -> DbResult<usize> {
    conn.execute(
        "UPDATE suppressed_wakes SET delivered_at = NULL, replay_pending = 1
         WHERE id = ?1 AND delivered_at IS NOT NULL AND fact_kind = 'message'
           AND subscription_id IS NULL
           AND job_id = (SELECT job_id FROM turns WHERE id = ?2)",
        params![notice_id, turn_id],
    )
    .await
    .map(|changed| changed as usize)
    .map_err(Into::into)
}

// WHY: a reverted row whose key already has a pending row is deleted, not
// restored; restoring it would fail the partial unique index and the revert.
async fn return_to_pending_conn(
    conn: &cairn_db::storage::TrackedConnection,
    stamped_by: &str,
    bind: &str,
) -> DbResult<usize> {
    let mut stamped = Vec::new();
    {
        let mut rows = conn
            .query(
                &format!(
                    "SELECT id, recipient, \"key\", retired_at IS NOT NULL FROM attention_pushes
                      WHERE {stamped_by} ORDER BY rowid DESC"
                ),
                params![bind],
            )
            .await?;
        while let Some(row) = rows.next().await? {
            stamped.push((row.text(0)?, row.text(1)?, row.text(2)?, row.i64(3)? != 0));
        }
    }
    let mut restored = 0usize;
    for (id, recipient, key, retired) in stamped {
        let superseded = !retired && {
            let mut pending = conn
                .query(
                    "SELECT 1 FROM attention_pushes
                      WHERE recipient = ?1 AND \"key\" = ?2
                        AND delivered_event_id IS NULL AND retired_at IS NULL
                      LIMIT 1",
                    params![recipient.as_str(), key.as_str()],
                )
                .await?;
            pending.next().await?.is_some()
        };
        if superseded {
            conn.execute(
                "DELETE FROM attention_pushes WHERE id = ?1",
                params![id.as_str()],
            )
            .await?;
        } else {
            restored += conn
                .execute(
                    "UPDATE attention_pushes SET delivered_event_id = NULL WHERE id = ?1",
                    params![id.as_str()],
                )
                .await? as usize;
        }
    }
    Ok(restored)
}

pub(crate) async fn turn_run_went_live(
    conn: &cairn_db::storage::TrackedConnection,
    turn_id: &str,
) -> DbResult<bool> {
    let mut reached_process = conn
        .query(
            "SELECT 1 FROM turns t JOIN runs r ON r.id = t.run_id
             WHERE t.id = ?1 AND r.started_at IS NOT NULL",
            params![turn_id],
        )
        .await?;
    Ok(reached_process.next().await?.is_some())
}

pub async fn return_withdrawn_delivery_conn(
    conn: &cairn_db::storage::TrackedConnection,
    withdrawn: &cairn_db::storage::WithdrawnAdmission,
) {
    let Some(turn_id) = withdrawn.turn_id.as_deref() else {
        return;
    };
    match revert_turn_deliveries_conn(conn, turn_id, TurnDelivery::Unknown).await {
        Ok(0) => {}
        Ok(restored) => log::info!(
            "withdrawn launch {} returned {restored} input(s) from turn {turn_id} to the pending queue",
            withdrawn.request_id
        ),
        Err(error) => log::warn!(
            "withdrawn launch {} could not return turn {turn_id}'s attention delivery ({error}); that wake will not be redelivered",
            withdrawn.request_id
        ),
    }
}

pub async fn revert_turn_deliveries(
    db: &LocalDb,
    turn_id: &str,
    delivery: TurnDelivery,
) -> DbResult<usize> {
    let turn_id = turn_id.to_string();
    db.write(|conn| {
        let turn_id = turn_id.clone();
        Box::pin(async move { revert_turn_deliveries_conn(conn, &turn_id, delivery).await })
    })
    .await
}
