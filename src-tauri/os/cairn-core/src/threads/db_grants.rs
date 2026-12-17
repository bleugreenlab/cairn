//! Issue-scoped row-write grants on a thread's store.
//! Mutators use the caller's main-database transaction; resolution lapses grants
//! in that same database, and reopening never clears the lapse.
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;
use serde::Serialize;

use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DbGrant {
    pub id: String,
    pub thread_id: String,
    pub issue_id: String,
    pub issue_uri: String,
    pub tables: Vec<String>,
    pub granted_by: String,
    pub granted_at: i64,
}

const LIVE: &str = concat!(
    "SELECT g.id, g.thread_id, g.issue_id, p.key, i.number,
    g.tables_json, g.granted_by, g.granted_at
    FROM thread_db_grants g JOIN issues i ON i.id = g.issue_id
    JOIN projects p ON p.id = g.project_id
    WHERE g.revoked_at IS NULL AND g.lapsed_at IS NULL
      AND i.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ")"
);

fn from_row(row: &cairn_db::turso::Row) -> DbResult<DbGrant> {
    Ok(DbGrant {
        id: row.text(0)?,
        thread_id: row.text(1)?,
        issue_id: row.text(2)?,
        issue_uri: cairn_uri::build_issue_uri(&row.text(3)?, row.get::<i32>(4)?),
        tables: serde_json::from_str(&row.text(5)?)
            .map_err(|error| DbError::Row(error.to_string()))?,
        granted_by: row.text(6)?,
        granted_at: row.i64(7)?,
    })
}

pub async fn live_for(db: &LocalDb, thread_id: &str, issue_id: &str) -> DbResult<Option<DbGrant>> {
    let thread_id = thread_id.to_string();
    let issue_id = issue_id.to_string();
    db.read(move |conn| {
        let thread_id = thread_id.clone();
        let issue_id = issue_id.clone();
        Box::pin(async move { live_for_conn(conn, &thread_id, &issue_id).await })
    })
    .await
}

async fn live_for_conn(
    conn: &TrackedConnection,
    thread_id: &str,
    issue_id: &str,
) -> DbResult<Option<DbGrant>> {
    let mut rows = conn
        .query(
            &format!("{LIVE} AND g.thread_id = ?1 AND g.issue_id = ?2"),
            params![thread_id, issue_id],
        )
        .await?;
    rows.next().await?.map(|row| from_row(&row)).transpose()
}

pub async fn live_on_thread(db: &LocalDb, thread_id: &str) -> DbResult<Vec<DbGrant>> {
    let thread_id = thread_id.to_string();
    db.read(move |conn| {
        let thread_id = thread_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    &format!("{LIVE} AND g.thread_id = ?1 ORDER BY g.granted_at, g.id"),
                    params![thread_id],
                )
                .await?;
            let mut grants = Vec::new();
            while let Some(row) = rows.next().await? {
                grants.push(from_row(&row)?);
            }
            Ok(grants)
        })
    })
    .await
}

fn normalize_tables(tables: &[String]) -> DbResult<Vec<String>> {
    let mut normalized: Vec<String> = Vec::new();
    for table in tables {
        if table.trim().is_empty() {
            return Err(DbError::Internal("grant tables must not be empty".into()));
        }
        if !normalized
            .iter()
            .any(|existing| existing.eq_ignore_ascii_case(table))
        {
            normalized.push(table.clone());
        }
    }
    if normalized.is_empty() {
        return Err(DbError::Internal(
            "a grant requires at least one table".into(),
        ));
    }
    Ok(normalized)
}

/// Caller validates store table existence and ownership before entering this
/// transaction. Project identity and issue liveness are checked again here.
pub async fn grant(
    conn: &TrackedConnection,
    thread_id: &str,
    issue_id: &str,
    tables: &[String],
    by: &str,
) -> DbResult<DbGrant> {
    let tables = normalize_tables(tables)?;
    let mut rows = conn
        .query(
            concat!(
                "SELECT t.project_id FROM threads t JOIN issues i ON i.project_id = t.project_id
         WHERE t.id = ?1 AND i.id = ?2 AND i.status NOT IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                ")"
            ),
            params![thread_id, issue_id],
        )
        .await?;
    let project_id = rows
        .next()
        .await?
        .map(|row| row.get::<String>(0))
        .transpose()?
        .ok_or_else(|| {
            DbError::Internal("a grant requires an unresolved issue in the thread's project".into())
        })?;
    drop(rows);
    if let Some(existing) = live_for_conn(conn, thread_id, issue_id).await? {
        let mut combined = existing.tables;
        combined.extend(tables);
        let combined = normalize_tables(&combined)?;
        let json = serde_json::to_string(&combined)
            .map_err(|error| DbError::Internal(error.to_string()))?;
        conn.execute(
            "UPDATE thread_db_grants SET tables_json = ?1 WHERE id = ?2",
            params![json, existing.id],
        )
        .await?;
    } else {
        let id = cairn_common::ids::mint_child(thread_id);
        let now = chrono::Utc::now().timestamp();
        let json =
            serde_json::to_string(&tables).map_err(|error| DbError::Internal(error.to_string()))?;
        conn.execute(
            "INSERT INTO thread_db_grants (id, project_id, thread_id, issue_id, tables_json, granted_by, granted_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![id, project_id, thread_id, issue_id, json, by, now],
        ).await?;
    }
    live_for_conn(conn, thread_id, issue_id)
        .await?
        .ok_or_else(|| DbError::Internal("grant disappeared in its transaction".into()))
}

/// Removing the last table revokes the row rather than leaving an empty grant.
pub async fn revoke(
    conn: &TrackedConnection,
    thread_id: &str,
    issue_id: &str,
    tables: Option<&[String]>,
    by: &str,
) -> DbResult<()> {
    let Some(existing) = live_for_conn(conn, thread_id, issue_id).await? else {
        return Err(DbError::Internal(
            "there is no live grant to revoke for this issue".into(),
        ));
    };
    let remaining: Vec<String> = match tables {
        Some(tables) => {
            let tables = normalize_tables(tables)?;
            for table in &tables {
                if !existing
                    .tables
                    .iter()
                    .any(|held| held.eq_ignore_ascii_case(table))
                {
                    return Err(DbError::Internal(format!(
                        "`{table}` is not on {}'s grant; nothing revoked",
                        existing.issue_uri
                    )));
                }
            }
            existing
                .tables
                .into_iter()
                .filter(|table| {
                    !tables
                        .iter()
                        .any(|remove| remove.eq_ignore_ascii_case(table))
                })
                .collect()
        }
        None => Vec::new(),
    };
    if remaining.is_empty() {
        conn.execute(
            "UPDATE thread_db_grants SET revoked_at = ?1, revoked_by = ?2 WHERE id = ?3",
            params![chrono::Utc::now().timestamp(), by, existing.id],
        )
        .await?;
    } else {
        let json = serde_json::to_string(&remaining)
            .map_err(|error| DbError::Internal(error.to_string()))?;
        conn.execute(
            "UPDATE thread_db_grants SET tables_json = ?1 WHERE id = ?2",
            params![json, existing.id],
        )
        .await?;
    }
    Ok(())
}

pub async fn lapse_for_issue(conn: &TrackedConnection, issue_id: &str, now: i64) -> DbResult<()> {
    conn.execute(
        "UPDATE thread_db_grants SET lapsed_at = ?1
         WHERE issue_id = ?2 AND revoked_at IS NULL AND lapsed_at IS NULL",
        params![now, issue_id],
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn persisted_grants_union_revoke_and_never_revive_on_reopen() {
        let db = cairn_core_base::storage::migrated_test_db("db-grant-lifecycle").await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p-grant', 'default', 'Grant', 'grant', '/tmp/grant', 1, 1);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
             VALUES ('t-grant', 'p-grant', 'owner', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES ('i-grant', 'p-grant', 1, 'Grantee', 'backlog', 'backlog', 'none', 1, 1);"
        ).await.unwrap();
        let original = db
            .write(|conn| {
                Box::pin(async move {
                    let first =
                        grant(conn, "t-grant", "i-grant", &["board".into()], "operator").await?;
                    let extended = grant(
                        conn,
                        "t-grant",
                        "i-grant",
                        &["BOARD".into(), "notes".into()],
                        "operator",
                    )
                    .await?;
                    assert_eq!(first.id, extended.id);
                    assert_eq!(extended.tables, ["board", "notes"]);
                    assert!(revoke(
                        conn,
                        "t-grant",
                        "i-grant",
                        Some(&["absent".into()]),
                        "operator"
                    )
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("not on"));
                    revoke(
                        conn,
                        "t-grant",
                        "i-grant",
                        Some(&["BOARD".into()]),
                        "operator",
                    )
                    .await?;
                    Ok(first.id)
                })
            })
            .await
            .unwrap();
        let current = live_for(&db, "t-grant", "i-grant").await.unwrap().unwrap();
        assert_eq!(current.tables, ["notes"]);
        assert_eq!(current.issue_uri, "cairn://p/grant/1");
        assert_eq!(live_on_thread(&db, "t-grant").await.unwrap().len(), 1);
        crate::issues::crud::resolve(
            &db,
            &cairn_core_base::services::RealClock,
            "i-grant",
            crate::transitions::Resolution::Closed,
            "test-device",
        )
        .await
        .unwrap();
        assert!(live_for(&db, "t-grant", "i-grant").await.unwrap().is_none());
        crate::issues::crud::unresolve(&db, &cairn_core_base::services::RealClock, "i-grant")
            .await
            .unwrap();
        assert!(live_on_thread(&db, "t-grant").await.unwrap().is_empty());
        let fresh = db
            .write(|conn| {
                Box::pin(async move {
                    grant(conn, "t-grant", "i-grant", &["board".into()], "operator").await
                })
            })
            .await
            .unwrap();
        assert_ne!(fresh.id, original);
        db.write(|conn| {
            Box::pin(async move { revoke(conn, "t-grant", "i-grant", None, "operator").await })
        })
        .await
        .unwrap();
        assert!(live_for(&db, "t-grant", "i-grant").await.unwrap().is_none());
        let error = db
            .write(|conn| {
                Box::pin(async move { revoke(conn, "t-grant", "i-grant", None, "operator").await })
            })
            .await
            .unwrap_err();
        assert!(error.to_string().contains("no live grant"));
    }
}
