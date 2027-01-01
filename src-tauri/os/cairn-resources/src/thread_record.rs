use cairn_db::turso::params;

use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_tenets::TenetView;

pub(crate) const OPEN_KINDS: &[&str] = &["watch", "question", "queue"];

pub(crate) const OPEN_ROWS_READ: usize = 40;

pub(crate) const RECENT_ROWS_READ: usize = 12;

pub(crate) const HEADLINES_READ: usize = 10;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Intent {
    pub current_intent: String,
    pub working: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalRow {
    pub id: i64,
    pub ts: String,
    pub kind: String,
    pub note: String,
    pub refs: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadlineRow {
    pub id: i64,
    pub line: String,
    pub link: String,
    pub seconds_left: i64,
}

#[derive(Debug, Clone)]
pub struct ThreadRecord {
    pub intent: Intent,
    pub journal_open: Vec<JournalRow>,
    pub open_total: usize,
    pub journal_recent: Vec<JournalRow>,
    pub headlines: Vec<HeadlineRow>,
    pub headlines_live: usize,
    pub headline_reader: cairn_core_base::threads::headlines::ReaderCursor,
    pub read_at: i64,
    pub tenets: Vec<TenetView>,
    pub thread_id: String,
    pub project_id: String,
    pub project_key: String,
    pub thread_name: String,
}

pub async fn load(db: &LocalDb, job_id: &str) -> Result<ThreadRecord, String> {
    let owner = record_owner(db, job_id).await?;
    cairn_core_base::threads::db_store::require_record(db, &owner.thread_id).await?;
    let (intent, journal_open, open_total, journal_recent) =
        read_record(db, &owner.thread_id).await?;
    let (headlines, headlines_live) = read_headlines(db, &owner.thread_id).await?;
    let headline_reader =
        cairn_core_base::threads::headlines::reporting_cursor(db, &owner.thread_id).await?;
    let tenets = cairn_tenets::for_thread(db, &owner.thread_id).await?;
    Ok(ThreadRecord {
        intent,
        journal_open,
        open_total,
        journal_recent,
        headlines,
        headlines_live,
        headline_reader,
        read_at: chrono::Utc::now().timestamp(),
        tenets,
        thread_id: owner.thread_id,
        project_id: owner.project_id,
        project_key: owner.project_key,
        thread_name: owner.thread_name,
    })
}

async fn read_record(
    db: &LocalDb,
    thread_id: &str,
) -> Result<(Intent, Vec<JournalRow>, usize, Vec<JournalRow>), String> {
    let kinds = OPEN_KINDS
        .iter()
        .map(|kind| format!("'{kind}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let intent = db
        .query_opt(
            "SELECT current_intent, working FROM thread_intent WHERE thread_id = ?1 AND id = 1",
            (thread_id.to_string(),),
            |row| {
                Ok(Intent {
                    current_intent: row.text(0)?,
                    working: row.text(1)?,
                })
            },
        )
        .await
        .map_err(|error| format!("failed to read the thread's intent: {error}"))?
        .unwrap_or_default();
    let open = db
        .query_all(
            format!(
                "SELECT id, ts, kind, note, refs FROM thread_journal
                 WHERE thread_id = ?1 AND kind IN ({kinds}) AND resolved_at IS NULL
                 ORDER BY id DESC LIMIT {OPEN_ROWS_READ}"
            ),
            (thread_id.to_string(),),
            journal_row,
        )
        .await
        .map_err(|error| format!("failed to read the thread's open journal rows: {error}"))?;
    let open_total = db
        .query_opt_i64(
            format!("SELECT COUNT(*) FROM thread_journal WHERE thread_id = ?1 AND kind IN ({kinds}) AND resolved_at IS NULL"),
            (thread_id.to_string(),),
        )
        .await
        .map_err(|error| format!("failed to count the thread's open journal rows: {error}"))?
        .unwrap_or(0) as usize;
    let recent = db
        .query_all(
            format!(
                "SELECT id, ts, kind, note, refs FROM thread_journal
                 WHERE thread_id = ?1 AND kind NOT IN ({kinds})
                 ORDER BY id DESC LIMIT {RECENT_ROWS_READ}"
            ),
            (thread_id.to_string(),),
            journal_row,
        )
        .await
        .map_err(|error| format!("failed to read the thread's journal: {error}"))?;
    Ok((intent, open, open_total, recent))
}

pub async fn read_headlines(
    db: &LocalDb,
    thread_id: &str,
) -> Result<(Vec<HeadlineRow>, usize), String> {
    const LIVE: &str = "until > strftime('%Y-%m-%dT%H:%M:%SZ','now')";
    let rows = db
        .query_all(
            format!(
                "SELECT id, line, ref,
                        CAST(strftime('%s', until) AS INTEGER) - CAST(strftime('%s', 'now') AS INTEGER)
                 FROM thread_headlines WHERE thread_id = ?1 AND {LIVE}
                 ORDER BY id DESC LIMIT {HEADLINES_READ}"
            ),
            (thread_id.to_string(),),
            |row| {
                Ok(HeadlineRow {
                    id: row.i64(0)?,
                    line: row.text(1)?,
                    link: row.text(2)?,
                    seconds_left: row.i64(3)?,
                })
            },
        )
        .await
        .map_err(|error| format!("failed to read the thread's headlines: {error}"))?;
    let live = db
        .query_opt_i64(
            format!("SELECT COUNT(*) FROM thread_headlines WHERE thread_id = ?1 AND {LIVE}"),
            (thread_id.to_string(),),
        )
        .await
        .map_err(|error| format!("failed to count the thread's headlines: {error}"))?
        .unwrap_or(0) as usize;
    Ok((rows, live))
}

fn journal_row(row: &cairn_db::turso::Row) -> cairn_core_base::storage::DbResult<JournalRow> {
    let refs: String = row.text(4)?;
    Ok(JournalRow {
        id: row.i64(0)?,
        ts: row.text(1)?,
        kind: row.text(2)?,
        note: row.text(3)?,
        refs: serde_json::from_str::<Vec<serde_json::Value>>(&refs)
            .unwrap_or_default()
            .into_iter()
            .map(|value| match value {
                serde_json::Value::String(text) => text,
                other => other.to_string(),
            })
            .collect(),
    })
}

struct RecordOwner {
    thread_id: String,
    thread_name: String,
    project_id: String,
    project_key: String,
}

async fn record_owner(db: &LocalDb, job_id: &str) -> Result<RecordOwner, String> {
    db.query_opt(
        "SELECT t.id, t.name, p.id, p.key
         FROM jobs j
         JOIN threads t ON t.id = j.thread_id
         JOIN projects p ON p.id = t.project_id
         WHERE j.id = ?1",
        params![job_id.to_string()],
        |row| {
            Ok(RecordOwner {
                thread_id: row.text(0)?,
                thread_name: row.text(1)?,
                project_id: row.text(2)?,
                project_key: row.text(3)?,
            })
        },
    )
    .await
    .map_err(|error| format!("failed to resolve the job's thread: {error}"))?
    .ok_or_else(|| "the job has no thread owner".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_store_read_takes_open_rows_newest_first_and_leaves_resolved_ones_out() {
        let db = std::sync::Arc::new(cairn_core_base::storage::migrated_test_db("record.db").await);
        let store = cairn_core_base::threads::testing::seed_record(&db, "owner").await;
        store
            .execute_script(
                "UPDATE intent SET current_intent = 'Ship it', working = 'Benchmarks' WHERE id = 1;
                 INSERT INTO journal(kind, note, refs) VALUES ('watch', 'First watch', '[\"cairn://p/cairn/1\"]');
                 INSERT INTO journal(kind, note) VALUES ('decision', 'Chose leases');
                 INSERT INTO journal(kind, note) VALUES ('question', 'Who owns it?');
                 INSERT INTO journal(kind, note) VALUES ('queue', 'Retired already');
                 UPDATE journal SET resolution = 'done' WHERE note = 'Retired already';",
            )
            .await
            .unwrap();
        let (intent, open, total, recent) = read_record(&db, "owner").await.unwrap();
        assert_eq!(
            intent,
            Intent {
                current_intent: "Ship it".into(),
                working: "Benchmarks".into()
            }
        );
        assert_eq!(
            open.iter().map(|row| row.note.as_str()).collect::<Vec<_>>(),
            ["Who owns it?", "First watch"]
        );
        assert_eq!(total, 2);
        assert_eq!(open[1].refs, ["cairn://p/cairn/1"]);
        assert_eq!(
            recent
                .iter()
                .map(|row| row.note.as_str())
                .collect::<Vec<_>>(),
            ["Chose leases"]
        );
    }
}
