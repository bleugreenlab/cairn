use crate::models::Event;
use crate::storage::events::columns::{event_from_row, EVENT_COLUMNS};
use crate::storage::events::reconstruct::reconstruct_events;
use crate::storage::{DbResult, LocalDb, RowExt};
use serde_json::Value;

const INTERRUPTED: &str = "[Request interrupted";
const TRIGGERS: [&str; 2] = ["user", "attention:briefing"];
const TRIGGER_CANDIDATES: i64 = 3;
const MAX_FILES: i64 = 4096;

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Standing {
    pub issue_id: Option<String>,
    pub issue_number: Option<i64>,
    pub issue: Option<(String, String)>,
    pub thread_id: Option<String>,
    pub parent_job_id: Option<String>,
    pub session_id: Option<String>,
    pub session_started: i64,
}

pub async fn standing(db: &LocalDb, job_id: &str) -> DbResult<Option<Standing>> {
    db.query_opt(
        "SELECT j.issue_id, i.number, i.title, COALESCE(i.description, ''), j.thread_id,
                j.parent_job_id, s.id, COALESCE(s.created_at, 0)
           FROM jobs j
           LEFT JOIN issues i ON i.id = j.issue_id
           LEFT JOIN sessions s ON s.id = j.current_session_id
          WHERE j.id = ?1",
        (job_id.to_owned(),),
        |row| {
            let title = row.opt_text(2)?;
            Ok(Standing {
                issue_id: row.opt_text(0)?,
                issue_number: row.opt_i64(1)?,
                issue: title.zip(row.opt_text(3)?),
                thread_id: row.opt_text(4)?,
                parent_job_id: row.opt_text(5)?,
                session_id: row.opt_text(6)?,
                session_started: row.i64(7)?,
            })
        },
    )
    .await
}

fn content(event: &Event) -> Option<String> {
    serde_json::from_str::<Value>(&event.data)
        .ok()?
        .get("content")?
        .as_str()
        .map(str::to_owned)
}

async fn events(db: &LocalDb, sql: String, binds: [String; 2]) -> DbResult<Vec<Event>> {
    let found = db.query_all(sql, binds, event_from_row).await?;
    Ok(reconstruct_events(db, found).await)
}

fn columns() -> String {
    EVENT_COLUMNS
        .split(',')
        .map(|column| format!("e.{}", column.trim()))
        .collect::<Vec<_>>()
        .join(", ")
}

pub async fn latest_trigger(db: &LocalDb, session_id: &str) -> DbResult<Option<(String, String)>> {
    let sql = format!(
        "SELECT {} FROM runs r CROSS JOIN events e
          WHERE r.session_id = ?1 AND e.event_type = ?2 AND e.run_id = r.id
            AND e.parent_tool_use_id IS NULL
          ORDER BY e.created_at DESC, e.sequence DESC LIMIT {TRIGGER_CANDIDATES}",
        columns()
    );
    let mut latest: Option<(i64, i32, String, String)> = None;
    for event_type in TRIGGERS {
        let binds = [session_id.to_owned(), event_type.to_owned()];
        for event in events(db, sql.clone(), binds).await? {
            let Some(text) = content(&event).filter(|text| !text.starts_with(INTERRUPTED)) else {
                continue;
            };
            if latest
                .as_ref()
                .is_none_or(|old| (old.0, old.1) < (event.created_at, event.sequence))
            {
                latest = Some((event.created_at, event.sequence, event.event_type, text));
            }
            break;
        }
    }
    Ok(latest.map(|(_, _, event_type, text)| (event_type, text)))
}

pub async fn launch_text(db: &LocalDb, job_id: &str) -> DbResult<Option<String>> {
    let sql = format!(
        "SELECT {} FROM runs r CROSS JOIN events e
          WHERE r.job_id = ?1 AND e.event_type = ?2 AND e.run_id = r.id
          ORDER BY e.created_at, e.sequence LIMIT 1",
        columns()
    );
    let found = events(db, sql, [job_id.to_owned(), "user:launch".to_owned()]).await?;
    Ok(found.first().and_then(content))
}

pub async fn open_todos(db: &LocalDb, job_id: &str) -> DbResult<Vec<String>> {
    db.query_all(
        "SELECT content FROM todos WHERE job_id = ?1 AND status <> 'completed' ORDER BY position",
        (job_id.to_owned(),),
        |row| row.text(0),
    )
    .await
}

pub async fn latest_plan(db: &LocalDb, job_id: &str) -> DbResult<Option<String>> {
    let data = db
        .query_opt(
            "SELECT data FROM artifacts WHERE job_id = ?1 AND output_name = 'plan'
              ORDER BY version DESC LIMIT 1",
            (job_id.to_owned(),),
            |row| row.text(0),
        )
        .await?;
    Ok(data
        .and_then(|data| serde_json::from_str::<Value>(&data).ok())
        .map(|plan| {
            let part = |key: &str| plan.get(key).and_then(Value::as_str).unwrap_or_default();
            format!("{}\n{}", part("title"), part("content"))
        }))
}

pub async fn working_note(db: &LocalDb, thread_id: &str) -> DbResult<Option<String>> {
    db.query_opt(
        "SELECT working FROM thread_intent WHERE thread_id = ?1 AND id = 1",
        (thread_id.to_owned(),),
        |row| row.text(0),
    )
    .await
}

pub async fn files_touched(db: &LocalDb, job_id: &str, since: i64) -> DbResult<Vec<String>> {
    db.query_all(
        "SELECT DISTINCT file_path FROM job_file_activity
          WHERE job_id = ?1 AND created_at >= ?2 LIMIT ?3",
        (job_id.to_owned(), since, MAX_FILES),
        |row| row.text(0),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{migrated_test_db, TEST_PROJECT_SQL};

    #[tokio::test]
    async fn the_latest_trigger_and_first_launch_come_from_the_right_runs() {
        let db = migrated_test_db("situation").await;
        let event = |id: &str, run: &str, at: i64, kind: &str, text: &str| {
            format!(
                "INSERT INTO events (id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
                 VALUES ('{id}', '{run}', 's2', {at}, {at}, '{kind}', '{{\"content\":\"{text}\"}}', {at});"
            )
        };
        db.execute_script(format!(
            "{TEST_PROJECT_SQL}
             INSERT INTO issues (id, project_id, number, title, description, status, created_at, updated_at)
               VALUES ('i', 'project', 7, 'Title', 'Body', 'active', 1, 1);
             INSERT INTO jobs (id, issue_id, project_id, status, created_at, updated_at)
               VALUES ('j', 'i', 'project', 'running', 1, 1);
             INSERT INTO sessions (id, job_id, created_at, updated_at)
               VALUES ('s1', 'j', 1, 1), ('s2', 'j', 50, 50);
             UPDATE jobs SET current_session_id = 's2' WHERE id = 'j';
             INSERT INTO runs (id, job_id, project_id, session_id, run_seq, created_at, updated_at)
               VALUES ('r1', 'j', 'project', 's1', 1, 1, 1), ('r2', 'j', 'project', 's2', 2, 50, 50);
             {}{}{}{}{}
             INSERT INTO todos (id, job_id, todo_id, content, status, position, created_at, updated_at)
               VALUES ('t1', 'j', '1', 'done', 'completed', 1, 1, 1), ('t2', 'j', '2', 'next', 'pending', 2, 1, 1);
             INSERT INTO job_file_activity (id, job_id, file_path, action, created_at)
               VALUES ('a', 'j', 'old.rs', 'read', 10), ('b', 'j', 'new.rs', 'read', 60);",
            event("e1", "r1", 2, "user:launch", "first"),
            event("e2", "r1", 3, "user", "another session"),
            event("e3", "r2", 51, "user", "older"),
            event("e4", "r2", 52, "attention:briefing", "woken"),
            event("e5", "r2", 53, "user", "[Request interrupted by user]"),
        ))
        .await
        .unwrap();
        let standing = standing(&db, "j").await.unwrap().unwrap();
        assert_eq!(standing.session_id.as_deref(), Some("s2"));
        assert_eq!(standing.issue, Some(("Title".into(), "Body".into())));
        assert_eq!(
            latest_trigger(&db, "s2").await.unwrap(),
            Some(("attention:briefing".into(), "woken".into()))
        );
        assert_eq!(
            launch_text(&db, "j").await.unwrap().as_deref(),
            Some("first")
        );
        assert_eq!(open_todos(&db, "j").await.unwrap(), ["next"]);
        assert_eq!(
            files_touched(&db, "j", standing.session_started)
                .await
                .unwrap(),
            ["new.rs"]
        );
    }
}
