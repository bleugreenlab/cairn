use cairn_db::turso::params;

use crate::storage::{DbResult, LocalDb, RowExt};

use super::model::now_ts;

pub async fn read_cursor(db: &LocalDb, recipient: &str, source: &str) -> DbResult<Option<i64>> {
    let recipient = recipient.to_string();
    let source = source.to_string();
    db.read(|conn| {
        let recipient = recipient.clone();
        let source = source.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT position FROM attention_read_cursors
                     WHERE recipient=?1 AND source=?2 LIMIT 1",
                    params![recipient.as_str(), source.as_str()],
                )
                .await?;
            match rows.next().await? {
                Some(row) => Ok(Some(row.i64(0)?)),
                None => Ok(None),
            }
        })
    })
    .await
}

pub async fn read_cursor_updated_at(
    db: &LocalDb,
    recipient: &str,
    source: &str,
) -> DbResult<Option<i64>> {
    let recipient = recipient.to_string();
    let source = source.to_string();
    db.read(|conn| {
        let recipient = recipient.clone();
        let source = source.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT updated_at FROM attention_read_cursors
                     WHERE recipient=?1 AND source=?2 LIMIT 1",
                    params![recipient.as_str(), source.as_str()],
                )
                .await?;
            match rows.next().await? {
                Some(row) => Ok(Some(row.i64(0)?)),
                None => Ok(None),
            }
        })
    })
    .await
}

// WHY: duplicates cairn_db's `archived_run_sql` and `archived_session_sql`;
// change all copies together.
const ARCHIVED_TURN_SQL: &str = "CASE WHEN turns.run_id IS NOT NULL
         THEN EXISTS (SELECT 1 FROM history_tier_runs archived_m
                 JOIN history_tier archived_h ON archived_h.scope_id = archived_m.scope_id
                 WHERE archived_m.run_id = turns.run_id AND archived_h.evicted_at IS NOT NULL)
         ELSE EXISTS (SELECT 1 FROM history_tier_sessions archived_m
                 JOIN history_tier archived_h ON archived_h.scope_id = archived_m.scope_id
                 WHERE archived_m.session_id = turns.session_id AND archived_h.evicted_at IS NOT NULL)
       END";

pub(crate) fn archived_turn_sql(archive: bool) -> &'static str {
    if archive {
        ARCHIVED_TURN_SQL
    } else {
        "0"
    }
}

pub(crate) fn job_chat_turns_where(archive: bool) -> String {
    if !archive {
        return "job_id = ?1 AND EXISTS (SELECT 1 FROM events e WHERE e.turn_id = turns.id)"
            .to_string();
    }
    format!(
        "job_id = ?1 AND (EXISTS (SELECT 1 FROM events e WHERE e.turn_id = turns.id)
                          OR {ARCHIVED_TURN_SQL})"
    )
}

pub(crate) fn job_chat_turns_sql(archive: bool) -> String {
    format!(
        "SELECT COUNT(*) FROM turns WHERE {}",
        job_chat_turns_where(archive)
    )
}

pub(crate) async fn count_job_chat_turns(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    archive: bool,
) -> DbResult<i64> {
    let mut rows = conn
        .query(&job_chat_turns_sql(archive), params![job_id])
        .await?;
    match rows.next().await? {
        Some(row) => Ok(row.i64(0)?),
        None => Ok(0),
    }
}

// WHY: the tail must be counted in the same synchronous span that rendered the
// chat; an await between them lets the cursor skip an unseen turn.
pub async fn advance_read_cursors_conn(
    conn: &cairn_db::storage::TrackedConnection,
    push_ids: &[String],
) -> DbResult<()> {
    let now = now_ts();
    let mut archive = None;
    for id in push_ids {
        let mut rows = conn
            .query(
                "SELECT recipient, key FROM attention_pushes WHERE id=?1 LIMIT 1",
                params![id.as_str()],
            )
            .await?;
        let Some(row) = rows.next().await? else {
            continue;
        };
        let recipient = row.text(0)?;
        let key = row.text(1)?;
        let Some(child_job_id) = key.strip_prefix("catchup:") else {
            continue;
        };
        let archive = match archive {
            Some(archive) => archive,
            None => *archive
                .insert(cairn_db::storage::events::history::has_history_catalog_conn(conn).await?),
        };
        let tail = count_job_chat_turns(conn, child_job_id, archive).await?;
        let updated = conn
            .execute(
                "UPDATE attention_read_cursors
                 SET position=MAX(position, ?3), updated_at=?4
                 WHERE recipient=?1 AND source=?2",
                params![recipient.as_str(), child_job_id, tail, now],
            )
            .await?;
        if updated == 0 {
            conn.execute(
                "INSERT INTO attention_read_cursors(recipient, source, position, updated_at)
                 VALUES(?1,?2,?3,?4)",
                params![recipient.as_str(), child_job_id, tail, now],
            )
            .await?;
        }
    }
    Ok(())
}
