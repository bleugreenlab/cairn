mod active_history;
mod digest;
mod events;
mod projection;
mod reconcile;
mod records;
mod settlement;
mod skyline;
mod streams;
#[cfg(test)]
mod tests;
mod window;

pub use cairn_db::storage::events::columns::{event_from_row, EVENT_COLUMNS, EVENT_COLUMN_COUNT};
pub use digest::{last_event_for_session, LastEventDigest};
pub use events::{
    list_events, list_events_for_session, list_events_for_session_after_count,
    list_events_for_turn, list_events_limited, load_event_by_id, session_lineage_ids,
};
pub use reconcile::{
    reconcile_stale_runs_inner, reconcile_stale_runs_with, reconcile_stale_runs_with_claims,
    ReconcileResult,
};
pub use records::{
    get_pending_prompt, get_pending_prompt_for_job, get_run, list_runs, list_runs_for_job,
    list_runs_for_job_async, run_from_row, RUN_COLUMNS,
};
pub use settlement::{
    release_turn_of_stale_run, settle_stale_run, settle_stranded_turns, SettledTurn,
    SettledTurnOutcome, StaleRunSettlement, CODEX_HANDOFF_UNCONFIRMED_EXIT_REASON,
    ORPHAN_REAPED_EXIT_REASON,
};
pub use skyline::{
    active_stream_event_for_job_skyline, list_job_skyline_events, list_skyline_events_after_count,
    list_skyline_events_after_edge, SkylineEdge, SkylineEvents,
};
pub use streams::active_stream_event_for_session;
pub use window::{
    list_job_transcript_window, locate_job_event, JobTranscriptWindow, LogicalPosition,
    TranscriptPosition, TranscriptRollover, TranscriptWindow, HISTORY_FALLBACK_NOTICE,
    TRANSCRIPT_PAGE_LIMIT,
};

use cairn_db::error::CairnError;
use cairn_db::storage::events::history::HistoryError;
use cairn_db::storage::DbError;
use std::future::Future;

fn history_error(error: HistoryError) -> CairnError {
    CairnError::from(DbError::from(error))
}

pub fn run_query_db<T, Fut>(future: Fut) -> Result<T, CairnError>
where
    T: Send + 'static,
    Fut: Future<Output = Result<T, CairnError>> + Send + 'static,
{
    run_query_db_scoped(move || future)
}

fn run_query_db_scoped<T, F, Fut>(build: F) -> Result<T, CairnError>
where
    T: Send,
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = Result<T, CairnError>>,
{
    cairn_db::storage::run_db_blocking(move || async move { Ok(build().await) })
        .map_err(CairnError::Internal)?
}
