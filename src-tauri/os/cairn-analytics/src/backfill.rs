//! Analytics rollup backfill: the on-demand tool-invocation backfill and the
//! startup historical repair passes with their completion markers.

use cairn_db::storage::{DbResult, LocalDb, RowExt};

use super::queries;
use super::types::ToolBackfillSummary;

/// Run the incremental tool-invocation backfill (Tier B). Off the hot path;
/// safe to invoke on demand from the dashboard.
pub async fn backfill_tool_invocations(db: &LocalDb) -> DbResult<ToolBackfillSummary> {
    queries::backfill_tool_invocations(db).await
}

/// Run startup analytics rollup repair passes. Spawn it on a background task at
/// startup.
///
/// Live event inserts now maintain both rollups incrementally
/// (`queries::maintain_rollups_on_insert`, hooked into the insert transaction),
/// but events that predate that seam were never folded. The original historical
/// pass populates both tiers — the Tier A token/cost fold and the Tier B
/// reconstruct-based tool-invocation backfill — then records completion so it
/// never re-scans the whole events table on later startups. Before folding, it
/// fills `events.reported_model` for model-less jobs' events stored before that
/// column existed, so the fold can attribute them. Both passes are resumable: a
/// restart before completion continues the reported-model pass after its
/// cursor and folds only the runs still past their watermark, in bounded write
/// transactions, so live inserts never force the whole pass to start over.
///
/// A second marker versions the narrower result-timestamp repair added after `result_ts`
/// existed: installs that already completed the original pass only revisit runs
/// that have NULL-result tool_invocations rows. A third records the excerpt
/// and shape of the last 30 days' failed calls, indexed before
/// `tool_invocations` kept them.
pub async fn run_historical_backfill(db: &LocalDb) -> DbResult<()> {
    let ran_full_backfill = if historical_backfill_complete(db).await? {
        false
    } else {
        queries::backfill_reported_models(db).await?;
        let fold = queries::fold_token_rollup(db).await?;
        log::info!(
            "analytics token fold: candidates={} folded={} chunks={} widest_chunk={}",
            fold.candidates,
            fold.folded,
            fold.chunks,
            fold.widest_chunk
        );
        queries::backfill_tool_invocations(db).await?;
        mark_historical_backfill_complete(db).await?;
        true
    };

    if !marker_set(db, TOOL_RESULTS_MARKER).await? {
        if !ran_full_backfill {
            queries::reconcile_tool_invocation_results(db).await?;
        }
        set_marker(db, TOOL_RESULTS_MARKER).await?;
    }

    if !marker_set(db, TOOL_ERROR_TEXT_MARKER).await? {
        let filled = queries::backfill_tool_error_text(db).await?;
        log::info!(
            "analytics tool error text backfill: runs={} rows={}",
            filled.runs_processed,
            filled.rows_written
        );
        set_marker(db, TOOL_ERROR_TEXT_MARKER).await?;
    }

    Ok(())
}

/// `analytics_rollup_backfill_state` columns marking one-time Tier B repairs.
const TOOL_RESULTS_MARKER: &str = "tool_results_backfilled_at";
const TOOL_ERROR_TEXT_MARKER: &str = "tool_error_text_backfilled_at";

async fn historical_backfill_complete(db: &LocalDb) -> DbResult<bool> {
    db.query_one(
        "SELECT backfilled_at FROM analytics_rollup_backfill_state WHERE id = 1",
        (),
        |row| Ok(row.opt_i64(0)?.is_some()),
    )
    .await
}

async fn mark_historical_backfill_complete(db: &LocalDb) -> DbResult<()> {
    let now = chrono::Utc::now().timestamp();
    db.execute(
        "UPDATE analytics_rollup_backfill_state
         SET backfilled_at = ?1, reported_models_through = NULL
         WHERE id = 1",
        (now,),
    )
    .await
    .map(|_| ())
}

async fn marker_set(db: &LocalDb, marker: &'static str) -> DbResult<bool> {
    db.query_one(
        format!("SELECT {marker} FROM analytics_rollup_backfill_state WHERE id = 1"),
        (),
        |row| Ok(row.opt_i64(0)?.is_some()),
    )
    .await
}

async fn set_marker(db: &LocalDb, marker: &'static str) -> DbResult<()> {
    let now = chrono::Utc::now().timestamp();
    db.execute(
        format!("UPDATE analytics_rollup_backfill_state SET {marker} = ?1 WHERE id = 1"),
        (now,),
    )
    .await
    .map(|_| ())
}
