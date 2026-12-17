//! The one-time drain of the plain-pass rows `check_test_results` kept from
//! before cairn/7717 moved new ones into `check_observation_passes`: about 20
//! million rows on the 12-09 store, which the retention rule alone, one page
//! a turn, would never have reached (cairn/8866).
//!
//! A startup task runs [`cairn_core_base::storage::check_passes::drain_backlog`] with
//! the production pacing. Each page is one short write sized by the holds the
//! pages before it measured, and moves the stored cursor in that same write,
//! so a restart resumes rather than rescans and a finished walk makes every
//! later start a single read. The walk rests at least as long as each page
//! held, stands aside while any pooled write is queued for a slot or a fold is
//! in the engine, and stops for ten minutes when even its smallest page holds
//! past two seconds. Its cursor, the rows folded and the page control are
//! `check_pass_backlog_state`.
//!
//! Nothing waits on it: a test reads the same from a row or a pass set. The
//! freed pages stay inside the database file for reuse until the operator next
//! compacts it. [`BACKLOG_ENV`] set to `off` keeps it from starting.

use cairn_core_base::storage::check_passes::{
    backlog_state, drain_backlog, DrainPacing, DrainReport,
};
use cairn_core_base::storage::retention::evictor_enabled;
use cairn_core_base::storage::{DbResult, LocalDb};

/// `off` (or `0`, `false`, `no`) keeps the drain from starting at the next
/// start, the way `CAIRN_RETENTION_EVICTOR` stops the evictor. The retention
/// rule still folds the backlog at its own pace.
pub const BACKLOG_ENV: &str = "CAIRN_CHECK_PASS_BACKLOG";

/// A progress line every this many pages, so a long first drain is visible in
/// the runner log as well as in `check_pass_backlog_state`.
const PROGRESS_EVERY_PAGES: usize = 2_000;

/// Walk `check_test_results` from where the last call stopped to the end,
/// folding every plain-pass row into its observation's pass set. `None` when
/// the walk had already finished or [`BACKLOG_ENV`] turned it off.
pub(crate) async fn drain_check_pass_backlog(db: &LocalDb) -> DbResult<Option<DrainReport>> {
    if !evictor_enabled(std::env::var(BACKLOG_ENV).ok().as_deref()) {
        log::info!("check pass backlog: off ({BACKLOG_ENV})");
        return Ok(None);
    }
    if backlog_state(db).await?.completed {
        return Ok(None);
    }
    drain_backlog(db, DrainPacing::PRODUCTION, |page, report| {
        if report.pages.is_multiple_of(PROGRESS_EVERY_PAGES) && page.rows_asked > 0 {
            log::info!(
                "check pass backlog: folded {} rows in {} pages so far, cursor at rowid {}, \
                 page {} rows, longest write {} ms",
                report.folded,
                report.pages,
                page.cursor,
                page.rows_asked,
                report.longest_write.as_millis(),
            );
        }
        true
    })
    .await
    .map(Some)
}
