//! The one-time walk that brings execution snapshots written before skill
//! prompts were shared (cairn/7805) to the shape every writer now stores: each
//! skill's prompt by sha256, its text once in `snapshot_skill_prompts`
//! ([`cairn_core_base::storage::skill_prompts`]).
//!
//! Those snapshots copied every skill's full text, 1.5 GB of the 11-29 store's
//! 1.66 GB `executions` table. The walk goes by rowid, a page of at most
//! eight rows and 1 MiB of snapshot text. Each page is one short write that
//! stores the page's prompt texts and compare-and-swaps every row on the exact
//! text it read, so a row a writer changed in between keeps what its writer
//! stored. The cursor and the count advance in that same write, so a restart
//! resumes rather than rescans, and `completed_at` makes every later start a
//! single read. The logical log is folded by the shared rule as the walk goes,
//! and it rests between pages so the writer stays free for the work it serves.
//!
//! Nothing waits on it: an unshared snapshot reads exactly as before. The
//! freed pages stay inside the database file until the operator next compacts
//! it.

use std::time::Duration;

use cairn_core_base::storage::skill_prompts::{complete_sharing, share_page, sharing_state};
use cairn_core_base::storage::{fold_if_due, DbResult, FoldTally, LocalDb, FOLD_AT_LOG_BYTES};

/// Rest after each page in production.
pub(crate) const PAGE_PAUSE: Duration = Duration::from_millis(50);

/// What one [`share_snapshot_skill_prompts`] call did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SharingReport {
    pub pages: usize,
    pub rows_read: usize,
    pub rewritten: usize,
    /// Rows a writer changed between a page's read and its write.
    pub contended: usize,
    /// Sizes of the rewritten snapshots, before and after.
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub longest_write: Duration,
    pub folds: usize,
    /// The walk has reached the end, in this call or an earlier one.
    pub completed: bool,
}

/// Walk `executions` from where the last call stopped to the end, sharing
/// every snapshot that still carries a skill's prompt inline.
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
