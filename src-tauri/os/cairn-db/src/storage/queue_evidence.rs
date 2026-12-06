//! Private queue evidence outlives memberships and team-database availability.
//! Replay identities remain hot; verified content-addressed payloads move cold.
use super::content_store::content_hash;
use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};

pub(crate) const TERMINAL_JOBS_SQL: &str = "SELECT id FROM queue_placement_jobs WHERE state = ?1 AND completed_at < ?2 AND operational_payload_pruned_at IS NULL AND summary_delivered_generation >= summary_generation ORDER BY completed_at, id LIMIT 32";
pub(crate) const RETIRE_INSERTION_SQL: &str = "UPDATE queue_placement_jobs SET state = 'cancelled', completed_at = ?3, updated_at = ?3, lease_owner = NULL, lease_expires_at = NULL WHERE kind = 'insertion' AND execution_id = ?1 AND membership_id = ?2 AND state IN ('pending','leased')";

/// Called in the queue authority's removal transaction, only after it has
/// positively established final removal in the execution's owning database.
pub async fn retire_membership_conn(
    conn: &TrackedConnection,
    execution_id: &str,
    membership_id: &str,
    now: i64,
) -> DbResult<()> {
    for table in ["queue_placements", "queue_comparisons"] {
        conn.execute(format!("UPDATE {table} SET terminal_at = COALESCE(terminal_at, ?3) WHERE execution_id = ?1 AND membership_id = ?2"), (execution_id, membership_id, now)).await?;
    }
    conn.execute(RETIRE_INSERTION_SQL, (execution_id, membership_id, now))
        .await?;
    conn.execute("INSERT OR IGNORE INTO queue_overrides(id, project_id, owner_key, execution_id, membership_id, actor_json, operation, protection_before, protection_after, created_at) SELECT 'retire:' || execution_id || ':' || membership_id, project_id, owner_key, execution_id, membership_id, actor_json, 'membership_removed', 1, 0, ?3 FROM queue_position_locks WHERE execution_id = ?1 AND membership_id = ?2", (execution_id, membership_id, now)).await?;
    conn.execute(
        "DELETE FROM queue_position_locks WHERE execution_id = ?1 AND membership_id = ?2",
        (execution_id, membership_id),
    )
    .await?;
    Ok(())
}

/// Read hot or cold replay payload. Missing/corrupt archives are errors, never
/// silently empty comparisons. Export uses the same seam.
pub async fn replay_payload(
    db: &LocalDb,
    payload: &str,
    archive_hash: Option<&str>,
) -> DbResult<String> {
    let Some(hash) = archive_hash else {
        return Ok(payload.to_owned());
    };
    let store = db
        .content_store()
        .ok_or_else(|| DbError::Internal("queue replay archive is not installed".into()))?;
    let bytes = store
        .get(hash)
        .await
        .map_err(|e| DbError::Internal(e.to_string()))?
        .ok_or_else(|| DbError::Internal(format!("missing queue replay archive {hash}")))?;
    if content_hash(&bytes) != hash {
        return Err(DbError::Internal(format!(
            "corrupt queue replay archive {hash}"
        )));
    }
    String::from_utf8(bytes).map_err(|e| DbError::Internal(e.to_string()))
}

/// Bounded retention page; terminal snapshots cross the private/team boundary.
pub(crate) async fn maintain_page(db: &LocalDb, now: i64, history_cutoff: i64) -> DbResult<usize> {
    let mut changed = 0usize;
    // Keep receipts, throttle clocks, usage and pending passive delivery.
    for state in ["completed", "cancelled"] {
        let ids = db
            .query_all(TERMINAL_JOBS_SQL, (state, now - 7 * 86400), |row| {
                row.text(0)
            })
            .await?;
        for id in ids {
            changed += db.execute("UPDATE queue_placement_jobs SET payload = CASE WHEN json_type(payload, '$.queue_summary') IS NOT NULL THEN json_object('queue_summary', json_extract(payload, '$.queue_summary')) ELSE '{}' END, progress = '{}', operational_payload_pruned_at = ?3 WHERE id = ?1 AND state = ?4 AND completed_at < ?2 AND operational_payload_pruned_at IS NULL AND summary_delivered_generation >= summary_generation", (id, now - 7 * 86400, now, state)).await? as usize;
        }
    }
    let Some(store) = db.content_store() else {
        return Ok(changed);
    };
    for table in ["queue_placements", "queue_comparisons"] {
        let rows = db.query_all(format!("SELECT id, payload FROM {table} WHERE archive_hash IS NULL AND terminal_at < ?1 ORDER BY terminal_at, id LIMIT 16"), (history_cutoff,), |row| Ok((row.text(0)?, row.text(1)?))).await?;
        for (id, payload) in rows {
            let hash = content_hash(payload.as_bytes());
            store
                .put(&hash, payload.as_bytes())
                .await
                .map_err(|e| DbError::Internal(e.to_string()))?;
            // Prove durable bytes before swapping hot data for a locator.
            replay_payload(db, "", Some(&hash)).await?;
            changed += db.execute(format!("UPDATE {table} SET archive_hash = ?1, payload = '{{}}' WHERE id = ?2 AND archive_hash IS NULL AND payload = ?3 AND terminal_at < ?4"), (hash, id, payload, history_cutoff)).await? as usize;
        }
    }
    Ok(changed)
}
