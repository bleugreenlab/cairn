use cairn_db::storage::{DbResult, LocalDb, RowExt};

use super::queries;
use super::types::ToolBackfillSummary;

pub async fn backfill_tool_invocations(db: &LocalDb) -> DbResult<ToolBackfillSummary> {
    queries::backfill_tool_invocations(db).await
}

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
