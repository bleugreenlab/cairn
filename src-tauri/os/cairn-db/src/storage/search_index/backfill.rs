//! Resumable background backfills of the search outbox.
//!
//! A change to what a document holds reaches rows indexed before it only when
//! those rows are queued again. A full rebuild would do it, but a rebuild is
//! all-or-nothing and holds the index for its whole length. Instead a
//! migration seeds one `search_backfills` row per change, naming the source
//! table and the last rowid that existed when it ran (later rows are queued by
//! their own triggers), and the background drain calls [`enqueue_step`]
//! whenever the outbox is otherwise empty, so live writes always drain first.
//!
//! A step queues the upserts of one window of [`WINDOW`] source rowids and
//! advances the cursor in the same transaction. A crash therefore resumes at
//! the persisted cursor, and a row queued twice replaces its document by
//! source key rather than adding a second one.

use super::super::{DbResult, LocalDb, RowExt};

/// Source rowids one step covers. A window is a range of rowids, not of
/// matching rows, so a filtered source queues at most this many.
pub const WINDOW: i64 = 2000;

/// What one backfill re-queues: rows of `table` (matching `filter`) as outbox
/// entries of `outbox_table`/`content_type`, keyed by `id_column`.
struct Source {
    table: &'static str,
    id_column: &'static str,
    filter: Option<&'static str>,
    outbox_table: &'static str,
    content_type: &'static str,
    op: &'static str,
}

/// Every backfill this build knows, by the name its migration seeded. A row
/// whose name is not here (a downgrade) is left alone.
fn source(name: &str) -> Option<Source> {
    let upsert = |table, id_column, filter, outbox_table, content_type| Source {
        table,
        id_column,
        filter,
        outbox_table,
        content_type,
        op: "upsert",
    };
    Some(match name {
        // An issue's body gained its labels: re-queue every labelled issue.
        "issues-labels-v1" => upsert("issue_labels", "issue_id", None, "issues", "issue"),
        // A tenet's body gained its verdict and verdict comment.
        "tenets-v2" => upsert(
            "tenets",
            "id",
            Some("verdict IS NOT NULL OR comment IS NOT NULL"),
            "tenets",
            "tenet",
        ),
        // Thread rows are stored in seconds: resync each thread whole.
        "thread-rows-seconds-v1" => Source {
            table: "threads",
            id_column: "id",
            filter: None,
            outbox_table: super::THREAD_ROWS_OUTBOX_TABLE,
            content_type: "thread_row",
            op: "resync",
        },
        // Messages were dropped for want of a project.
        "messages-v1" => upsert("messages", "id", None, "messages", "message"),
        // An artifact's body gained the `{title, body}` shape's body.
        "artifacts-v2" => upsert(
            "artifacts",
            "id",
            Some("job_id IS NOT NULL"),
            "artifacts",
            "artifact",
        ),
        // An artifact's title became its own `title` rather than its type.
        "artifacts-title-v1" => upsert(
            "artifacts",
            "id",
            Some("job_id IS NOT NULL"),
            "artifacts",
            "artifact",
        ),
        // Assistant events the triggers did not queue.
        "assistant-events-v1" => upsert(
            "events",
            "id",
            Some("event_type = 'assistant'"),
            "events",
            "event",
        ),
        _ => return None,
    })
}

/// What one [`enqueue_step`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillStep {
    pub name: String,
    /// Outbox rows this step queued.
    pub queued: u64,
    /// Rows the backfill has queued in all, this step included.
    pub enqueued: i64,
    /// Whether this was the backfill's first step.
    pub started: bool,
    /// When the backfill finished, with when it began, if this step finished it.
    pub completed: Option<(i64, i64)>,
}

/// Queue the next window of the first unfinished backfill this build knows.
/// `None` when there is none.
pub async fn enqueue_step(db: &LocalDb) -> DbResult<Option<BackfillStep>> {
    db.write(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT name, cursor_rowid, upper_rowid, enqueued, started_at
                       FROM search_backfills
                      WHERE completed_at IS NULL
                      ORDER BY rowid",
                    (),
                )
                .await?;
            let mut pending = Vec::new();
            while let Some(row) = rows.next().await? {
                pending.push((
                    row.text(0)?,
                    row.i64(1)?,
                    row.i64(2)?,
                    row.i64(3)?,
                    row.opt_i64(4)?,
                ));
            }
            drop(rows);
            let Some((name, cursor, upper, enqueued, started_at, source)) = pending
                .into_iter()
                .find_map(|(name, cursor, upper, enqueued, started_at)| {
                    let source = source(&name)?;
                    Some((name, cursor, upper, enqueued, started_at, source))
                })
            else {
                return Ok(None);
            };
            let next = cursor.saturating_add(WINDOW).min(upper).max(cursor);
            let filter = source
                .filter
                .map(|filter| format!(" AND ({filter})"))
                .unwrap_or_default();
            let queued = conn
                .execute(
                    &format!(
                        "INSERT INTO search_outbox
                             (id, source_table, source_id, content_type, op, status, created_at)
                         SELECT lower(hex(randomblob(16))), '{}', {}, '{}', '{}', 'pending',
                                unixepoch()
                           FROM {}
                          WHERE rowid > ?1 AND rowid <= ?2{filter}
                          ORDER BY rowid",
                        source.outbox_table,
                        source.id_column,
                        source.content_type,
                        source.op,
                        source.table,
                    ),
                    (cursor, next),
                )
                .await?;
            let now = chrono::Utc::now().timestamp();
            let began = started_at.unwrap_or(now);
            let done = next >= upper;
            conn.execute(
                "UPDATE search_backfills
                    SET cursor_rowid = ?2, enqueued = enqueued + ?3,
                        started_at = ?4, completed_at = ?5
                  WHERE name = ?1",
                progress_params(&name, next, queued as i64, began, done.then_some(now)),
            )
            .await?;
            Ok(Some(BackfillStep {
                name,
                queued,
                enqueued: enqueued + queued as i64,
                started: started_at.is_none(),
                completed: done.then_some((began, now)),
            }))
        })
    })
    .await
}

/// The `search_backfills` update's parameters, in `?1..?5` order.
fn progress_params(
    name: &str,
    cursor: i64,
    queued: i64,
    started_at: i64,
    completed_at: Option<i64>,
) -> Vec<turso::Value> {
    vec![
        turso::Value::Text(name.to_string()),
        turso::Value::Integer(cursor),
        turso::Value::Integer(queued),
        turso::Value::Integer(started_at),
        completed_at.map_or(turso::Value::Null, turso::Value::Integer),
    ]
}

/// Mark every backfill finished: a rebuild has just read every source with
/// this build's queries, which is everything a backfill would queue.
pub async fn complete_all(db: &LocalDb) -> DbResult<()> {
    db.execute(
        "UPDATE search_backfills
            SET cursor_rowid = upper_rowid, completed_at = unixepoch()
          WHERE completed_at IS NULL",
        (),
    )
    .await?;
    Ok(())
}
