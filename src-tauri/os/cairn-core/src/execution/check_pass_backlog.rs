use cairn_core_base::storage::check_passes::{
    backlog_state, drain_backlog, DrainPacing, DrainReport,
};
use cairn_core_base::storage::retention::evictor_enabled;
use cairn_core_base::storage::{DbResult, LocalDb};

pub const BACKLOG_ENV: &str = "CAIRN_CHECK_PASS_BACKLOG";

const PROGRESS_EVERY_PAGES: usize = 2_000;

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
