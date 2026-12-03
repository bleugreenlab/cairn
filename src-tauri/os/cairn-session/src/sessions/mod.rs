//! Durable backend conversation identity and account binding.
use cairn_db::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_domain::Session;

pub async fn create_with_id(
    db: &LocalDb,
    id: &str,
    job_id: Option<&str>,
    chat_id: Option<&str>,
    backend: &str,
) -> Result<Session, String> {
    create_with_id_and_lineage(db, id, job_id, chat_id, backend, None, 1).await
}

pub async fn create_with_id_and_lineage(
    db: &LocalDb,
    id: &str,
    job_id: Option<&str>,
    chat_id: Option<&str>,
    backend: &str,
    parent_session_id: Option<&str>,
    sequence: i32,
) -> Result<Session, String> {
    let id = id.to_string();
    let job_id = job_id.map(str::to_string);
    let chat_id = chat_id.map(str::to_string);
    let backend = backend.to_string();
    let parent_session_id = parent_session_id.map(str::to_string);

    db.write(|conn| {
        let id = id.clone();
        let job_id = job_id.clone();
        let chat_id = chat_id.clone();
        let backend = backend.clone();
        let parent_session_id = parent_session_id.clone();
        Box::pin(async move {
            create_with_id_and_lineage_conn(
                conn,
                &id,
                job_id.as_deref(),
                chat_id.as_deref(),
                &backend,
                parent_session_id.as_deref(),
                sequence,
            )
            .await
        })
    })
    .await
    .map_err(|e| format!("Failed to create session: {e}"))
}

/// Load one session. A missing row and a failed lookup are told apart: a lock
/// or transaction error is not evidence the session is gone, and reporting it
/// as "not found" sends whoever reads it after the wrong cause.
pub async fn get(db: &LocalDb, session_id: &str) -> Result<Session, String> {
    let session_id = session_id.to_string();
    db.query_opt(
        "SELECT id, job_id, chat_id, backend, account_id, status, parent_session_id,
                replaced_by_id, terminal_reason, sequence, created_at,
                closed_at, updated_at, backend_id
         FROM sessions
         WHERE id = ?1",
        params![session_id.as_str()],
        session_from_row,
    )
    .await
    .map_err(|e| format!("Session lookup failed ({session_id}): {e}"))?
    .ok_or_else(|| format!("Session not found: {session_id}"))
}

pub async fn create_with_id_and_lineage_conn(
    conn: &cairn_db::storage::TrackedConnection,
    id: &str,
    job_id: Option<&str>,
    chat_id: Option<&str>,
    backend: &str,
    parent_session_id: Option<&str>,
    sequence: i32,
) -> DbResult<Session> {
    let now = chrono::Utc::now().timestamp();
    conn.execute(
        "INSERT INTO sessions(
            id, job_id, chat_id, backend, status, parent_session_id,
            replaced_by_id, terminal_reason, sequence, created_at,
            closed_at, updated_at, backend_id, channel_cursor_rowid
         )
         VALUES (
            ?1, ?2, ?3, ?4, 'open', ?5, NULL, NULL, ?6, ?7, NULL, ?8, NULL,
            (SELECT channel_cursor_rowid FROM sessions WHERE id = ?5)
         )",
        params![
            id,
            job_id,
            chat_id,
            backend,
            parent_session_id,
            sequence,
            now,
            now
        ],
    )
    .await?;

    load_session_conn(conn, id)
        .await?
        .ok_or_else(|| DbError::internal(format!("created session not found: {id}")))
}

pub async fn load_session_conn(
    conn: &cairn_db::storage::TrackedConnection,
    session_id: &str,
) -> DbResult<Option<Session>> {
    let mut rows = conn
        .query(
            "SELECT id, job_id, chat_id, backend, account_id, status, parent_session_id,
                    replaced_by_id, terminal_reason, sequence, created_at,
                    closed_at, updated_at, backend_id
             FROM sessions
             WHERE id = ?1",
            params![session_id],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| session_from_row(&row))
        .transpose()
}

fn session_from_row(row: &cairn_db::turso::Row) -> DbResult<Session> {
    let status = row.text(5)?.parse().map_err(|e: String| DbError::Row(e))?;

    Ok(Session {
        id: row.text(0)?,
        job_id: row.opt_text(1)?,
        chat_id: row.opt_text(2)?,
        backend: row.text(3)?,
        account_id: row.opt_text(4)?,
        status,
        parent_session_id: row.opt_text(6)?,
        replaced_by_id: row.opt_text(7)?,
        terminal_reason: row.opt_text(8)?,
        sequence: row.i64(9)? as i32,
        created_at: row.i64(10)?,
        closed_at: row.opt_i64(11)?,
        updated_at: row.i64(12)?,
        backend_id: row.opt_text(13)?,
    })
}

/// Persist the provider account selected for this backend conversation.
pub async fn set_account_id(
    db: &LocalDb,
    session_id: &str,
    account_id: &str,
) -> Result<(), String> {
    let changed = db
        .execute(
            "UPDATE sessions SET account_id = ?1, updated_at = ?2 WHERE id = ?3",
            params![account_id, chrono::Utc::now().timestamp(), session_id],
        )
        .await
        .map_err(|e| format!("Failed to pin session account: {e}"))?;
    if changed == 0 {
        return Err(format!("Session not found: {session_id}"));
    }
    Ok(())
}

/// Move an existing pin only if it still has the value the resolver observed.
/// A false result means another cold launch won and its durable choice must be
/// re-read and used for authentication.
pub async fn compare_and_set_account_id(
    db: &LocalDb,
    session_id: &str,
    expected_account_id: &str,
    account_id: &str,
) -> Result<bool, String> {
    db.execute(
        "UPDATE sessions SET account_id = ?1, updated_at = ?2 WHERE id = ?3 AND account_id = ?4",
        params![
            account_id,
            chrono::Utc::now().timestamp(),
            session_id,
            expected_account_id
        ],
    )
    .await
    .map(|changed| changed > 0)
    .map_err(|e| format!("Failed to atomically repin session account: {e}"))
}

/// Claim an unpinned session account without overwriting a concurrent winner.
pub async fn set_account_id_if_unset(
    db: &LocalDb,
    session_id: &str,
    account_id: &str,
) -> Result<bool, String> {
    db.execute(
        "UPDATE sessions SET account_id = ?1, updated_at = ?2 WHERE id = ?3 AND account_id IS NULL",
        params![account_id, chrono::Utc::now().timestamp(), session_id],
    )
    .await
    .map(|changed| changed > 0)
    .map_err(|e| format!("Failed to atomically pin session account: {e}"))
}

/// Where a conversation kept in one machine's local state lives, and the
/// provider's cumulative usage as of its last settled turn. Read across every
/// session row that carries the conversation's backend id, so a rotated or
/// replacement session finds what its predecessor recorded.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConversationResidence {
    /// The device id of the machine holding the conversation; `None` until a
    /// launch claims it.
    pub host_id: Option<String>,
    /// The provider's counters, as the JSON its session driver wrote.
    pub usage_baseline: Option<String>,
}

pub async fn conversation_residence(
    db: &LocalDb,
    session_id: &str,
    backend_id: Option<&str>,
) -> Result<ConversationResidence, String> {
    let backend_id = backend_id.unwrap_or_default();
    let latest = |column: &'static str| {
        format!(
            "SELECT {column} FROM sessions
             WHERE (id = ?1 OR (?2 <> '' AND backend_id = ?2)) AND {column} IS NOT NULL
             ORDER BY (id = ?1) DESC, updated_at DESC LIMIT 1"
        )
    };
    let mut residence = ConversationResidence::default();
    for (column, slot) in [
        ("host_id", &mut residence.host_id),
        ("usage_baseline", &mut residence.usage_baseline),
    ] {
        *slot = db
            .query_all(&latest(column), params![session_id, backend_id], |row| {
                row.opt_text(0)
            })
            .await
            .map_err(|e| format!("Failed to read the session's {column}: {e}"))?
            .into_iter()
            .next()
            .flatten();
    }
    Ok(residence)
}

/// Record `host_id` as the session's host unless one is already recorded.
pub async fn claim_host_if_unset(
    db: &LocalDb,
    session_id: &str,
    host_id: &str,
) -> Result<(), String> {
    db.execute(
        "UPDATE sessions SET host_id = ?1, updated_at = ?2 WHERE id = ?3 AND host_id IS NULL",
        params![host_id, chrono::Utc::now().timestamp(), session_id],
    )
    .await
    .map(|_| ())
    .map_err(|e| format!("Failed to record the session's host: {e}"))
}

/// Replace the session's usage baseline; `None` records that it is unknown.
pub async fn set_usage_baseline(
    db: &LocalDb,
    session_id: &str,
    baseline: Option<&str>,
) -> Result<(), String> {
    let now = chrono::Utc::now().timestamp();
    match baseline {
        Some(baseline) => {
            db.execute(
                "UPDATE sessions SET usage_baseline = ?1, updated_at = ?2 WHERE id = ?3",
                params![baseline, now, session_id],
            )
            .await
        }
        None => {
            db.execute(
                "UPDATE sessions SET usage_baseline = NULL, updated_at = ?1 WHERE id = ?2",
                params![now, session_id],
            )
            .await
        }
    }
    .map(|_| ())
    .map_err(|e| format!("Failed to record the session's usage baseline: {e}"))
}

/// Count sessions assigned to each account after its latest health snapshot.
/// The per-account cutoff is applied by the caller because snapshots differ.
pub async fn account_assignments(db: &LocalDb) -> Result<Vec<(String, i64)>, String> {
    db.query_all(
        "SELECT account_id, created_at FROM sessions WHERE account_id IS NOT NULL",
        (),
        |row| Ok((row.text(0)?, row.i64(1)?)),
    )
    .await
    .map_err(|e| format!("Failed to load session account assignments: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn connection_helpers_keep_session_sql_visible() {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(dir.path().join("sessions.db"))
            .await
            .unwrap();
        db.execute_batch(
            "INSERT INTO workspaces(id, name, created_at, updated_at)
             VALUES ('workspace', 'Test', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project', 'workspace', 'Test', 'test', '/tmp/test', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
             VALUES ('job', 'project', 'running', 1, 1);",
        )
        .await
        .unwrap();
        let conn = db.connect().await.unwrap();
        let parent =
            create_with_id_and_lineage_conn(&conn, "parent", Some("job"), None, "codex", None, 1)
                .await
                .unwrap();
        assert_eq!(parent.id, "parent");

        conn.execute(
            "UPDATE sessions SET channel_cursor_rowid = 42 WHERE id = 'parent'",
            (),
        )
        .await
        .unwrap();
        let child = create_with_id_and_lineage_conn(
            &conn,
            "child",
            Some("job"),
            None,
            "codex",
            Some("parent"),
            2,
        )
        .await
        .unwrap();
        assert_eq!(child.parent_session_id.as_deref(), Some("parent"));
        assert_eq!(child.sequence, 2);
        assert_eq!(
            db.query_opt_i64(
                "SELECT channel_cursor_rowid FROM sessions WHERE id = 'child'",
                ()
            )
            .await
            .unwrap(),
            Some(42)
        );
        assert!(load_session_conn(&conn, "absent").await.unwrap().is_none());
    }

    /// A replacement session carrying the same conversation finds the host
    /// and baseline its predecessor recorded; a claimed host is never moved.
    #[tokio::test]
    async fn residence_follows_the_conversation_and_a_host_is_claimed_once() {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(dir.path().join("residence.db"))
            .await
            .unwrap();
        db.execute_batch(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'T', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'w', 'T', 't', '/tmp/t', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
             VALUES ('job', 'p', 'running', 1, 1);",
        )
        .await
        .unwrap();
        create_with_id(&db, "first", Some("job"), None, "agy")
            .await
            .unwrap();
        create_with_id(&db, "second", Some("job"), None, "agy")
            .await
            .unwrap();
        db.execute_batch("UPDATE sessions SET backend_id = 'conv' WHERE id IN ('first', 'second')")
            .await
            .unwrap();

        assert_eq!(
            conversation_residence(&db, "second", Some("conv"))
                .await
                .unwrap(),
            ConversationResidence::default()
        );
        claim_host_if_unset(&db, "first", "mac").await.unwrap();
        claim_host_if_unset(&db, "first", "linux").await.unwrap();
        set_usage_baseline(&db, "first", Some(r#"{"input_tokens":5}"#))
            .await
            .unwrap();
        let residence = conversation_residence(&db, "second", Some("conv"))
            .await
            .unwrap();
        assert_eq!(residence.host_id.as_deref(), Some("mac"));
        assert_eq!(
            residence.usage_baseline.as_deref(),
            Some(r#"{"input_tokens":5}"#)
        );
        // Another conversation sees none of it.
        assert_eq!(
            conversation_residence(&db, "other", None).await.unwrap(),
            ConversationResidence::default()
        );
        set_usage_baseline(&db, "first", None).await.unwrap();
        assert_eq!(
            conversation_residence(&db, "first", None)
                .await
                .unwrap()
                .usage_baseline,
            None
        );
    }
}
