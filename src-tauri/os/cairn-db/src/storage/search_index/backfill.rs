use super::super::{DbResult, LocalDb, RowExt};

pub const WINDOW: i64 = 2000;

// WHY: one job's renumbering can read every archived pack it ever wrote, and a drain holds
// live indexing until its batch is done.
const JOB_WINDOW: i64 = 200;

struct Source {
    window: i64,
    table: &'static str,
    id_column: &'static str,
    filter: Option<&'static str>,
    outbox_table: &'static str,
    content_type: &'static str,
    op: &'static str,
}

fn source(name: &str) -> Option<Source> {
    let upsert = |table, id_column, filter, outbox_table, content_type| Source {
        window: WINDOW,
        table,
        id_column,
        filter,
        outbox_table,
        content_type,
        op: "upsert",
    };
    Some(match name {
        "issues-labels-v1" => upsert("issue_labels", "issue_id", None, "issues", "issue"),
        "tenet-rationales-v1" => upsert("tenets", "id", Some("revision > 1"), "tenets", "tenet"),
        "tenets-v2" => upsert(
            "tenets",
            "id",
            Some("verdict IS NOT NULL OR comment IS NOT NULL"),
            "tenets",
            "tenet",
        ),
        "notices-v1" => upsert("resource_notices", "id", None, "resource_notices", "notice"),
        "requests-v1" => upsert("requests", "id", None, "requests", "request"),
        "questions-v1" => upsert(
            "prompts",
            "id",
            Some("uri_segment IS NOT NULL AND (response IS NOT NULL OR withdrawn_at IS NOT NULL)"),
            "prompts",
            "question",
        ),
        "threads-v1" => upsert("threads", "id", None, "threads", "thread"),
        "job-turn-numbers-v1" => Source {
            window: JOB_WINDOW,
            table: "jobs",
            id_column: "id",
            filter: Some(
                "(SELECT COUNT(DISTINCT r.session_id) FROM runs r WHERE r.job_id = jobs.id) > 1",
            ),
            outbox_table: super::outbox::JOB_TURNS_OUTBOX_TABLE,
            content_type: "event",
            op: "resync",
        },
        "thread-rows-seconds-v1" => Source {
            window: WINDOW,
            table: "threads",
            id_column: "id",
            filter: None,
            outbox_table: super::THREAD_ROWS_OUTBOX_TABLE,
            content_type: "thread_row",
            op: "resync",
        },
        "messages-v1" => upsert("messages", "id", None, "messages", "message"),
        "messages-sender-identity-v1" => upsert(
            "messages",
            "id",
            Some(
                "sender_appearance_json IS NOT NULL OR (sender_run_id IS NOT NULL AND \
                 (sender_name IN ('operator', 'external') OR sender_name LIKE 'operator via %'))",
            ),
            "messages",
            "message",
        ),
        "artifacts-v2" => upsert(
            "artifacts",
            "id",
            Some("job_id IS NOT NULL"),
            "artifacts",
            "artifact",
        ),
        "artifacts-title-v1" => upsert(
            "artifacts",
            "id",
            Some("job_id IS NOT NULL"),
            "artifacts",
            "artifact",
        ),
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillStep {
    pub name: String,
    pub queued: u64,
    pub enqueued: i64,
    pub started: bool,
    pub completed: Option<(i64, i64)>,
}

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
            let next = cursor.saturating_add(source.window).min(upper).max(cursor);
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
