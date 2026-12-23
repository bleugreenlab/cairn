use cairn_db::turso::params;

use crate::storage::{DbResult, LocalDb, RowExt};

use super::types::*;

// WHY: a restart crashes every run, stranding their notices. Measured: 2,789 of
// 3,418 pending rows were over a week old, so one day bounds the stack.
pub const NOTICE_DELIVERY_HORIZON_SECS: i64 = 24 * 60 * 60;

pub async fn record_live_comment_side_channel_message(
    db: &LocalDb,
    job_id: &str,
    issue_uri: &str,
    rendered: &str,
) -> Result<SuppressedWake, String> {
    record_live_comment_side_channel_message_with_key(db, job_id, issue_uri, rendered, None).await
}

pub async fn record_live_comment_side_channel_message_with_key(
    db: &LocalDb,
    job_id: &str,
    issue_uri: &str,
    rendered: &str,
    stable_id: Option<&str>,
) -> Result<SuppressedWake, String> {
    insert_message_wake_row(
        db,
        stable_id,
        None,
        job_id,
        SOURCE_KIND_ISSUE_COMMENT,
        Some(issue_uri),
        FACT_KIND_MESSAGE,
        Some(issue_uri),
        rendered,
    )
    .await
}

pub async fn record_live_issue_message_side_channel_message(
    db: &LocalDb,
    job_id: &str,
    issue_uri: &str,
    rendered: &str,
) -> Result<SuppressedWake, String> {
    insert_message_wake_row(
        db,
        None,
        None,
        job_id,
        SOURCE_KIND_ISSUE_MESSAGE,
        Some(issue_uri),
        FACT_KIND_MESSAGE,
        Some(issue_uri),
        rendered,
    )
    .await
}

pub fn run_batch_notice_id(request_id: &str) -> String {
    format!("run-batch:{request_id}")
}

pub fn durable_wait_notice_id(wait_id: &str) -> String {
    format!("durable-wait:{wait_id}")
}

pub fn write_outcome_notice_id(run_id: &str, call: &str) -> String {
    format!("write-outcome:{run_id}:{call}")
}

pub async fn peek_pending_live_side_channel_for_job(
    db: &LocalDb,
    job_id: &str,
) -> Result<Vec<SuppressedWake>, String> {
    let job_id = job_id.to_string();
    let cutoff = chrono::Utc::now().timestamp() - NOTICE_DELIVERY_HORIZON_SECS;
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move { select_pending_live_side_channel(conn, &job_id, cutoff).await })
    })
    .await
    .map_err(|error| format!("Failed to peek pending side-channel wake messages: {error}"))
}

pub async fn claim_pending_live_side_channel_for_job_async(
    db: &LocalDb,
    job_id: &str,
) -> Result<Vec<SuppressedWake>, String> {
    let job_id = job_id.to_string();
    let now = chrono::Utc::now().timestamp();
    let cutoff = now - NOTICE_DELIVERY_HORIZON_SECS;
    db.write(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut notices = select_pending_live_side_channel(conn, &job_id, cutoff).await?;
            if !notices.is_empty() {
                conn.execute(
                    "UPDATE suppressed_wakes
                     SET delivered_at = ?1, updated_at = ?1
                     WHERE job_id = ?2 AND delivered_at IS NULL
                       AND subscription_id IS NULL AND content IS NOT NULL
                       AND fact_kind = 'message'
                       AND (created_at > ?3 OR replay_pending = 1)",
                    params![now, job_id.as_str(), cutoff],
                )
                .await?;
                for notice in &mut notices {
                    notice.delivered_at = Some(now);
                    notice.updated_at = now;
                }
            }
            Ok(notices)
        })
    })
    .await
    .map_err(|error| format!("Failed to claim pending side-channel wake messages: {error}"))
}

pub async fn claim_pending_live_side_channel_by_id_async(
    db: &LocalDb,
    job_id: &str,
    id: &str,
) -> Result<bool, String> {
    let (job_id, id) = (job_id.to_string(), id.to_string());
    let now = chrono::Utc::now().timestamp();
    let cutoff = now - NOTICE_DELIVERY_HORIZON_SECS;
    db.write(|conn| {
        let (job_id, id) = (job_id.clone(), id.clone());
        Box::pin(async move {
            let claimed = conn
                .execute(
                    "UPDATE suppressed_wakes
                     SET delivered_at = ?1, updated_at = ?1
                     WHERE id = ?2 AND job_id = ?3 AND delivered_at IS NULL
                       AND subscription_id IS NULL AND content IS NOT NULL
                       AND fact_kind = 'message'
                       AND (created_at > ?4 OR replay_pending = 1)",
                    params![now, id.as_str(), job_id.as_str(), cutoff],
                )
                .await?;
            Ok(claimed == 1)
        })
    })
    .await
    .map_err(|error| format!("Failed to claim side-channel wake message: {error}"))
}

pub async fn unclaim_live_side_channel_by_id_async(db: &LocalDb, id: &str) -> Result<(), String> {
    let id = id.to_string();
    db.write(|conn| {
        let id = id.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE suppressed_wakes SET delivered_at = NULL
                 WHERE id = ?1 AND subscription_id IS NULL AND fact_kind = 'message'",
                params![id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("Failed to unclaim side-channel wake message: {error}"))
}

async fn select_pending_live_side_channel(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    cutoff: i64,
) -> DbResult<Vec<SuppressedWake>> {
    let mut rows = conn
        .query(
            "SELECT id, subscription_id, job_id, source_kind, source_ref, fact_kind,
                    occurrences, latest_detail_uri, content, created_at, updated_at, delivered_at, late_tool_result_json, replay_pending
             FROM suppressed_wakes
             WHERE job_id = ?1 AND delivered_at IS NULL
               AND subscription_id IS NULL AND content IS NOT NULL
               AND fact_kind = 'message'
               AND (created_at > ?2 OR replay_pending = 1)
             ORDER BY created_at ASC, id ASC",
            params![job_id, cutoff],
        )
        .await?;
    let mut notices = Vec::new();
    while let Some(row) = rows.next().await? {
        let mut notice = suppressed_from_row(&row)?;
        notice.replay_pending = row.i64(13)? != 0;
        notice.late_tool_result = row.opt_text(12)?.and_then(|json| {
            serde_json::from_str(&json)
                .inspect_err(|error| log::warn!("Could not load late result metadata: {error}"))
                .ok()
        });
        notices.push(notice);
    }
    Ok(notices)
}

#[allow(clippy::too_many_arguments)]
async fn insert_message_wake_row(
    db: &LocalDb,
    stable_id: Option<&str>,
    subscription_id: Option<&str>,
    job_id: &str,
    source_kind: &str,
    source_ref: Option<&str>,
    fact_kind: &str,
    detail_uri: Option<&str>,
    content: &str,
) -> Result<SuppressedWake, String> {
    let id = stable_id
        .map(ToString::to_string)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let now = chrono::Utc::now().timestamp();
    let subscription_id = subscription_id.map(ToString::to_string);
    let job_id = job_id.to_string();
    let source_kind = source_kind.to_string();
    let source_ref = source_ref.map(cairn_uri::canonicalize_uri_identity);
    let fact_kind = fact_kind.to_string();
    let detail_uri = detail_uri.map(cairn_uri::canonicalize_uri_identity);
    let content = content.to_string();
    db.write(|conn| {
        let id = id.clone();
        let subscription_id = subscription_id.clone();
        let job_id = job_id.clone();
        let source_kind = source_kind.clone();
        let source_ref = source_ref.clone();
        let fact_kind = fact_kind.clone();
        let detail_uri = detail_uri.clone();
        let content = content.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT OR IGNORE INTO suppressed_wakes
                 (id, subscription_id, job_id, source_kind, source_ref, fact_kind,
                  occurrences, latest_detail_uri, content, created_at, updated_at, delivered_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, ?7, ?8, ?9, ?9, NULL)",
                params![
                    id.as_str(),
                    subscription_id.as_deref(),
                    job_id.as_str(),
                    source_kind.as_str(),
                    source_ref.as_deref(),
                    fact_kind.as_str(),
                    detail_uri.as_deref(),
                    content.as_str(),
                    now
                ],
            )
            .await?;
            let mut rows = conn
                .query(
                    "SELECT id, subscription_id, job_id, source_kind, source_ref, fact_kind,
                            occurrences, latest_detail_uri, content, created_at, updated_at, delivered_at
                     FROM suppressed_wakes WHERE id = ?1",
                    params![id.as_str()],
                )
                .await?;
            let row = rows
                .next()
                .await?
                .ok_or_else(|| crate::storage::DbError::Row("missing wake message".to_string()))?;
            suppressed_from_row(&row)
        })
    })
    .await
    .map_err(|error| format!("Failed to record wake message: {error}"))
}
