use std::sync::Arc;

use cairn_db::storage::{DbResult, TrackedConnection};
use cairn_db::turso::params;
use cairn_models::interface::rewind::{
    DeliveryReceipt, ProviderCheckpoint, ProviderPin, RewindProvider,
};

use cairn_core_base::storage::{LocalDb, RowExt};

const RUN_PAGE: i64 = 32;

pub(crate) fn bind_delivered_turn(
    db: &Arc<LocalDb>,
    run_id: &str,
    turn_id: Option<&str>,
    receipt: Option<DeliveryReceipt>,
) {
    let db = db.clone();
    let (run, turn) = (run_id.to_string(), turn_id.map(str::to_string));
    let bound = cairn_core_base::storage::run_db_blocking(move || async move {
        bind_delivery(&db, &run, turn.as_deref(), receipt)
            .await
            .map_err(|error| error.to_string())
    });
    match bound {
        Ok(0) => {}
        Ok(count) => log::debug!(
            "bound a rewind checkpoint to {count} operator deliveries of turn {turn_id:?} (run {run_id})"
        ),
        Err(error) => log::warn!(
            "rewind checkpoint for turn {turn_id:?} (run {run_id}) not recorded; its messages will be replaced cold: {error}"
        ),
    }
}

// WHY: Do not occupy a write slot during the history search; the revision check fences changes between the read and write.
#[doc(hidden)]
pub async fn bind_delivery(
    db: &LocalDb,
    run_id: &str,
    turn_id: Option<&str>,
    receipt: Option<DeliveryReceipt>,
) -> DbResult<usize> {
    let (run, turn) = (run_id.to_string(), turn_id.map(str::to_string));
    let resolved = db
        .read(move |conn| {
            Box::pin(async move { resolve(conn, &run, turn.as_deref(), receipt).await })
        })
        .await?;
    let Some(binding) = resolved else {
        return Ok(0);
    };
    db.write(|conn| {
        let binding = binding.clone();
        Box::pin(async move { record(conn, &binding).await })
    })
    .await
}

#[derive(Clone)]
#[doc(hidden)]
pub struct Binding {
    delivery_id: String,
    revision: i64,
    #[doc(hidden)]
    pub checkpoint: ProviderCheckpoint,
}

#[doc(hidden)]
pub async fn record(conn: &TrackedConnection, binding: &Binding) -> DbResult<usize> {
    let bound = cairn_db::operator_deliveries::set_provider_checkpoint_conn(
        conn,
        &binding.delivery_id,
        binding.revision,
        &binding.checkpoint,
    )
    .await?;
    Ok(usize::from(bound))
}

struct Opening {
    id: String,
    revision: i64,
    event_id: String,
    item_ordinal: i64,
    bound: bool,
    backend: String,
    backend_id: Option<String>,
    job_id: Option<String>,
}

// WHY: A rewind would also drop earlier input from this turn, so later bundle items and steers must be replaced cold.
#[doc(hidden)]
pub async fn resolve(
    conn: &TrackedConnection,
    run_id: &str,
    turn_id: Option<&str>,
    receipt: Option<DeliveryReceipt>,
) -> DbResult<Option<Binding>> {
    let mut rows = conn
        .query(
            "SELECT d.id, d.current_revision, d.event_id, d.item_ordinal,
                    d.provider_checkpoint IS NOT NULL,
                    s.backend, s.backend_id, s.job_id
             FROM operator_deliveries d JOIN sessions s ON s.id = d.session_id
             WHERE d.run_id = ?1 AND (?2 IS NULL OR d.turn_id = ?2)
             ORDER BY d.delivery_order, d.item_ordinal
             LIMIT 1",
            params![run_id, turn_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let first = Opening {
        id: row.text(0)?,
        revision: row.i64(1)?,
        event_id: row.text(2)?,
        item_ordinal: row.i64(3)?,
        bound: row.i64(4)? != 0,
        backend: row.text(5)?,
        backend_id: row.opt_text(6)?,
        job_id: row.opt_text(7)?,
    };
    drop(rows);
    if first.item_ordinal != 0 || first.bound {
        return Ok(None);
    }
    let checkpoint = match RewindProvider::from_backend_key(&first.backend) {
        RewindProvider::Codex => {
            receipt
                .and_then(ProviderCheckpoint::from_receipt)
                .filter(|checkpoint| {
                    first
                        .backend_id
                        .as_deref()
                        .is_none_or(|bound| bound == checkpoint.conversation_id())
                })
        }
        RewindProvider::Claude => match (&first.job_id, &first.backend_id) {
            (Some(job_id), Some(conversation)) => {
                claude_checkpoint(conn, job_id, conversation, &first.event_id).await?
            }
            _ => None,
        },
        RewindProvider::Antigravity | RewindProvider::Other => None,
    };
    Ok(checkpoint.map(|checkpoint| Binding {
        delivery_id: first.id,
        revision: first.revision,
        checkpoint,
    }))
}

// WHY: An older assistant event cannot stand in for a missing anchor without dropping retained context.
// Use canonical job history order across runs, where timestamps can tie and local sequences restart.
async fn claude_checkpoint(
    conn: &TrackedConnection,
    job_id: &str,
    conversation: &str,
    event_id: &str,
) -> DbResult<Option<ProviderCheckpoint>> {
    let mut rows = conn
        .query(
            "SELECT e.run_id, e.created_at, e.rowid, r.created_at, r.rowid
             FROM events e JOIN runs r ON r.id = e.run_id
             WHERE e.id = ?1",
            params![event_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let delivered = (row.text(0)?, row.i64(1)?, row.i64(2)?);
    let mut run_key = (row.i64(3)?, row.i64(4)?);
    drop(rows);
    let mut found = last_reply_in_run(
        conn,
        &delivered.0,
        job_id,
        conversation,
        Some((delivered.1, delivered.2)),
    )
    .await?
    .map(|data| (delivered.0.clone(), data));
    while found.is_none() {
        let earlier = earlier_runs(conn, job_id, run_key).await?;
        let Some(&(_, created_at, rowid)) = earlier.last() else {
            break;
        };
        run_key = (created_at, rowid);
        for (run, ..) in earlier {
            if let Some(data) = last_reply_in_run(conn, &run, job_id, conversation, None).await? {
                found = Some((run, data));
                break;
            }
        }
    }
    let Some((anchor_run, data)) = found else {
        return Ok(None);
    };
    let Some(anchor) = serde_json::from_str::<crate::agent_process::stream::TranscriptEvent>(&data)
        .ok()
        .and_then(|event| event.claude_assistant_anchor().map(str::to_string))
    else {
        return Ok(None);
    };
    let Some(version) = claude_run_release(conn, &anchor_run).await? else {
        return Ok(None);
    };
    Ok(Some(ProviderCheckpoint::Claude {
        pin: ProviderPin::new(version, cairn_models::managed::claude::CLAUDE_INTEGRATION),
        conversation_id: conversation.to_string(),
        retained_assistant_uuid: anchor,
    }))
}

async fn last_reply_in_run(
    conn: &TrackedConnection,
    run_id: &str,
    job_id: &str,
    conversation: &str,
    before: Option<(i64, i64)>,
) -> DbResult<Option<String>> {
    let (created_at, rowid) = before.unzip();
    let mut rows = conn
        .query(
            "SELECT data FROM events
             WHERE run_id = ?1 AND event_type = 'assistant' AND parent_tool_use_id IS NULL
               AND session_id IN (SELECT id FROM sessions WHERE job_id = ?2 AND backend_id = ?3)
               AND (?4 IS NULL OR created_at < ?4 OR (created_at = ?4 AND rowid < ?5))
             ORDER BY created_at DESC, rowid DESC
             LIMIT 1",
            params![run_id, job_id, conversation, created_at, rowid],
        )
        .await?;
    let data = match rows.next().await? {
        Some(row) => Some(row.text(0)?),
        None => None,
    };
    drop(rows);
    Ok(data)
}

async fn earlier_runs(
    conn: &TrackedConnection,
    job_id: &str,
    before: (i64, i64),
) -> DbResult<Vec<(String, i64, i64)>> {
    let mut rows = conn
        .query(
            "SELECT id, created_at, rowid FROM runs
             WHERE job_id = ?1 AND (created_at < ?2 OR (created_at = ?2 AND rowid < ?3))
             ORDER BY created_at DESC, rowid DESC
             LIMIT ?4",
            params![job_id, before.0, before.1, RUN_PAGE],
        )
        .await?;
    let mut runs = Vec::new();
    while let Some(row) = rows.next().await? {
        runs.push((row.text(0)?, row.i64(1)?, row.i64(2)?));
    }
    Ok(runs)
}

async fn claude_run_release(conn: &TrackedConnection, run_id: &str) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT data FROM events
             WHERE run_id = ?1 AND event_type = 'system:init'
             ORDER BY created_at DESC, rowid DESC
             LIMIT 1",
            params![run_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let data = row.text(0)?;
    drop(rows);
    Ok(serde_json::from_str::<serde_json::Value>(&data)
        .ok()
        .and_then(|data| {
            data.pointer("/raw/claude_code_version")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
        }))
}
