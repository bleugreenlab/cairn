use std::time::Duration;

use cairn_core_base::storage::skill_prompts::{complete_sharing, share_page, sharing_state};
use cairn_core_base::storage::{fold_if_due, DbResult, FoldTally, LocalDb, FOLD_AT_LOG_BYTES};

pub(crate) const PAGE_PAUSE: Duration = Duration::from_millis(50);

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SharingReport {
    pub pages: usize,
    pub rows_read: usize,
    pub rewritten: usize,
    pub contended: usize,
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub longest_write: Duration,
    pub folds: usize,
    pub completed: bool,
}

pub(crate) async fn share_snapshot_skill_prompts(
    db: &LocalDb,
    pause: Duration,
) -> DbResult<SharingReport> {
    let mut report = SharingReport::default();
    let (mut cursor, completed) = sharing_state(db).await?;
    if completed {
        report.completed = true;
        return Ok(report);
    }
    let mut tally = FoldTally::default();
    loop {
        let (page, next) = share_page(db, cursor).await?;
        report.pages += 1;
        report.rows_read += page.rows_read;
        report.rewritten += page.rewritten;
        report.contended += page.contended;
        report.bytes_before += page.bytes_before;
        report.bytes_after += page.bytes_after;
        report.longest_write = report.longest_write.max(page.write);
        cursor = next;
        if page.done {
            report.completed = true;
            break;
        }
        fold_if_due(db, FOLD_AT_LOG_BYTES, &mut tally, "skill prompt sharing").await;
        tokio::time::sleep(pause).await;
    }
    complete_sharing(db).await?;
    report.folds = tally.folds;
    Ok(report)
}
