//! Private queue evidence outlives memberships and team-database availability.
//! Replay identities remain hot; verified content-addressed payloads move cold.
use super::content_store::content_hash;
use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};

pub(crate) const TERMINAL_JOBS_SQL: &str = "SELECT id FROM queue_placement_jobs WHERE state = ?1 AND completed_at < ?2 AND operational_payload_pruned_at IS NULL AND summary_delivered_generation >= summary_generation AND COALESCE(json_extract(payload, '$.notes_pending'), 0) != 1 ORDER BY completed_at, id LIMIT 32";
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

/// Rowid keysets advance over live and unknown rows, not only changed rows.
#[derive(Debug, Default, Clone)]
pub(crate) struct GatedEvidenceWalk {
    table: usize,
    after_rowid: i64,
}

impl GatedEvidenceWalk {
    pub(crate) fn finished(&self) -> bool {
        self.table == 2
    }
}

/// Positively terminal executions can retire evidence even without ever having
/// a queue membership. An absent execution is not evidence of termination.
pub(crate) async fn retire_gated_page(
    db: &LocalDb,
    now: i64,
    walk: &mut GatedEvidenceWalk,
) -> DbResult<usize> {
    let table = ["queue_placements", "queue_comparisons"][walk.table];
    let rows = db
        .query_all(
            format!("SELECT rowid FROM {table} WHERE rowid > ?1 ORDER BY rowid LIMIT 32"),
            (walk.after_rowid,),
            |row| row.i64(0),
        )
        .await?;
    if let Some(last) = rows.last() {
        walk.after_rowid = *last;
    }
    if rows.len() < 32 {
        walk.table += 1;
        walk.after_rowid = 0;
    }
    let sql = format!(
        concat!(
            "UPDATE {table} AS q SET terminal_at = (SELECT COALESCE(",
            "(SELECT COALESCE(i.merged_at,i.closed_at,i.done_at) FROM issues i WHERE i.id=e.issue_id),",
            "e.completed_at,?2) FROM executions e WHERE e.id=q.execution_id) ",
            "WHERE q.rowid=?1 AND q.membership_id='' AND q.terminal_at IS NULL ",
            "AND EXISTS (SELECT 1 FROM executions e WHERE e.id=q.execution_id AND (NOT (",
            crate::live_execution_sql!(),
            ") OR e.status IN ('complete','failed','cancelled','superseded','withdrawn')))"
        ),
        table = table,
    );
    db.write(move |conn| {
        let rows = rows.clone();
        let sql = sql.clone();
        Box::pin(async move {
            let mut changed = 0;
            for rowid in rows {
                changed += conn.execute(&sql, (rowid, now)).await? as usize;
            }
            Ok(changed)
        })
    })
    .await
}

/// Bounded retention page; terminal snapshots cross the private/team boundary.
pub(crate) async fn maintain_page(db: &LocalDb, now: i64, history_cutoff: i64) -> DbResult<usize> {
    let mut changed = 0usize;
    // Keep bounded selection counts and a compact positive-notice receipt for
    // measurement after verbose evidence is pruned. Preserve filing outcomes,
    // baselines and pending passive delivery. The baseline is the merge-patch target so null parent
    // identities remain data rather than being interpreted as key deletions.
    for state in ["completed", "cancelled"] {
        let ids = db
            .query_all(TERMINAL_JOBS_SQL, (state, now - 7 * 86400), |row| {
                row.text(0)
            })
            .await?;
        for id in ids {
            changed += db.execute("UPDATE queue_placement_jobs SET payload = json_patch(CASE WHEN json_type(payload, '$.measurement_baseline') = 'object' OR json_type(payload, '$.filing_outcome') = 'object' OR json_extract(payload, '$.skipped_no_issue') = 1 OR json_extract(payload, '$.skipped') = 1 THEN json_object('measurement_baseline', json_extract(payload, '$.measurement_baseline'), 'filing_outcome', json_extract(payload, '$.filing_outcome'), 'notice_recorded', json(CASE WHEN COALESCE(json_extract(payload, '$.notice_recorded'), 0) = 1 OR COALESCE(json_array_length(payload, '$.reported_overlaps'), 0) > 0 OR COALESCE(json_array_length(payload, '$.notified'), 0) > 0 THEN 'true' ELSE 'false' END), 'reported_at_filing', json(CASE WHEN COALESCE(json_extract(payload, '$.reported_at_filing'), 0) = 1 OR COALESCE(json_array_length(payload, '$.reported_overlaps'), 0) > 0 THEN 'true' ELSE 'false' END), 'passive_notice_recorded', json(CASE WHEN COALESCE(json_extract(payload, '$.passive_notice_recorded'), 0) = 1 OR COALESCE(json_array_length(payload, '$.notified'), 0) > 0 THEN 'true' ELSE 'false' END), 'skipped', json_extract(payload, '$.skipped'), 'skipped_no_issue', json_extract(payload, '$.skipped_no_issue'), 'skip_reason', json_extract(payload, '$.skip_reason'), 'floor', json_extract(payload, '$.floor'), 'effective_floor', json_extract(payload, '$.effective_floor'), 'calibration', json_extract(payload, '$.calibration'), 'linked', json_extract(payload, '$.linked'), 'eligible', json_extract(payload, '$.eligible'), 'vectored', json_extract(payload, '$.vectored'), 'unvectored', json_extract(payload, '$.unvectored')) ELSE '{}' END, json_patch(CASE WHEN json_type(payload, '$.queue_summary') IS NOT NULL THEN json_object('queue_summary', json_extract(payload, '$.queue_summary')) ELSE '{}' END, CASE WHEN json_type(payload, '$.queue_notes') = 'array' THEN json_object('queue_notes', json_extract(payload, '$.queue_notes')) ELSE '{}' END)), progress = '{}', operational_payload_pruned_at = ?3 WHERE id = ?1 AND state = ?4 AND completed_at < ?2 AND operational_payload_pruned_at IS NULL AND summary_delivered_generation >= summary_generation AND COALESCE(json_extract(payload, '$.notes_pending'), 0) != 1", (id, now - 7 * 86400, now, state)).await? as usize;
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
