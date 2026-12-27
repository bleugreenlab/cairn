use crate::services::Clock;
use crate::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_common::ids;
use cairn_db::error::CairnError;
use cairn_db::storage::address_lookup;
use cairn_db::turso::params;
use cairn_domain::{Comment, CommentSource, CreateComment};
use std::sync::Arc;

const COMMENT_COLUMNS: &str = "id, issue_id, content, source, created_at, seq";

fn comment_from_row(row: &cairn_db::turso::Row) -> DbResult<Comment> {
    Ok(Comment {
        id: row.text(0)?,
        issue_id: row.text(1)?,
        content: row.text(2)?,
        source: row.text(3)?.parse().unwrap_or(CommentSource::User),
        created_at: row.i64(4)?,
        seq: row.i64(5)?,
    })
}

pub async fn next_issue_comment_seq(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<i64> {
    let mut rows = conn
        .query(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM comments WHERE issue_id = ?1",
            params![issue_id],
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Row("comment seq query returned no row".to_string()))?;
    row.i64(0)
}

pub async fn id_for_issue_seq(
    db: &LocalDb,
    issue_id: &str,
    seq: i64,
) -> Result<Option<String>, CairnError> {
    let issue_id = issue_id.to_string();
    db.read(|conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move {
            address_lookup::COMMENT_BY_SEQ
                .fetch_one(conn, (issue_id.as_str(), seq))
                .await?
                .map(|row| row.text(0))
                .transpose()
        })
    })
    .await
    .map_err(CairnError::from)
}

pub async fn by_issue_seq(
    db: &LocalDb,
    issue_id: &str,
    seq: i64,
) -> Result<Option<Comment>, CairnError> {
    let issue_id = issue_id.to_string();
    db.read(|conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move {
            let Some(row) = address_lookup::COMMENT_BY_SEQ
                .fetch_one(conn, (issue_id.as_str(), seq))
                .await?
            else {
                return Ok(None);
            };
            load_conn(conn, &row.text(0)?).await.map(Some)
        })
    })
    .await
    .map_err(CairnError::from)
}

pub async fn owning_db_for_comment(
    dbs: &crate::db::DbState,
    comment_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    crate::routing::routing_db_for_id(dbs, comment_id).await
}

async fn load_conn(conn: &cairn_db::storage::TrackedConnection, id: &str) -> DbResult<Comment> {
    let sql = format!("SELECT {COMMENT_COLUMNS} FROM comments WHERE id = ?1");
    let mut rows = conn.query(&sql, params![id]).await?;
    rows.next()
        .await?
        .map(|row| comment_from_row(&row))
        .transpose()?
        .ok_or_else(|| DbError::Row(format!("comment not found: {id}")))
}

pub async fn list(db: &LocalDb, issue_id: &str) -> Result<Vec<Comment>, CairnError> {
    let issue_id = issue_id.to_string();
    db.read(|conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move {
            let sql = format!(
                "SELECT {COMMENT_COLUMNS}
                 FROM comments
                 WHERE issue_id = ?1
                 ORDER BY created_at ASC"
            );
            let mut rows = conn.query(&sql, params![issue_id.as_str()]).await?;
            let mut comments = Vec::new();
            while let Some(row) = rows.next().await? {
                comments.push(comment_from_row(&row)?);
            }
            Ok(comments)
        })
    })
    .await
    .map_err(CairnError::from)
}

pub async fn create(
    db: &LocalDb,
    clock: &dyn Clock,
    input: CreateComment,
) -> Result<Comment, CairnError> {
    create_attributed(db, clock, input, None).await
}

pub async fn create_attributed(
    db: &LocalDb,
    clock: &dyn Clock,
    input: CreateComment,
    appearance: Option<&cairn_common::identity::AppearanceSnapshot>,
) -> Result<Comment, CairnError> {
    let appearance = appearance
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| CairnError::from(DbError::internal(error.to_string())))?;
    let CreateComment {
        issue_id,
        content,
        source,
    } = input;
    let id = ids::mint_child(&issue_id);
    let created_at = clock.now();
    let source_text = source.to_string();

    db.write(|conn| {
        let id = id.clone();
        let issue_id = issue_id.clone();
        let content = content.clone();
        let source = source.clone();
        let source_text = source_text.clone();
        let appearance = appearance.clone();
        Box::pin(async move {
            let seq = insert_attributed_conn(
                conn,
                &id,
                &issue_id,
                &content,
                &source_text,
                created_at,
                appearance.as_deref(),
            )
            .await?;

            Ok(Comment {
                id,
                issue_id,
                content,
                source,
                created_at,
                seq,
            })
        })
    })
    .await
    .map_err(CairnError::from)
}

pub async fn insert_conn(
    conn: &cairn_db::storage::TrackedConnection,
    id: &str,
    issue_id: &str,
    content: &str,
    source: &str,
    created_at: i64,
) -> DbResult<i64> {
    insert_attributed_conn(conn, id, issue_id, content, source, created_at, None).await
}

async fn insert_attributed_conn(
    conn: &cairn_db::storage::TrackedConnection,
    id: &str,
    issue_id: &str,
    content: &str,
    source: &str,
    created_at: i64,
    appearance: Option<&str>,
) -> DbResult<i64> {
    let seq = next_issue_comment_seq(conn, issue_id).await?;
    conn.execute(
        "INSERT INTO comments (id, issue_id, content, source, created_at, seq, appearance_snapshot_json)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![id, issue_id, content, source, created_at, seq, appearance],
    )
    .await?;
    Ok(seq)
}

pub async fn update(db: &LocalDb, id: &str, content: &str) -> Result<Comment, CairnError> {
    let id = id.to_string();
    let content = content.to_string();
    db.write(|conn| {
        let id = id.clone();
        let content = content.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE comments SET content = ?1 WHERE id = ?2",
                params![content.as_str(), id.as_str()],
            )
            .await?;
            load_conn(conn, &id).await
        })
    })
    .await
    .map_err(|error| match error {
        DbError::Row(message) if message.starts_with("comment not found: ") => {
            CairnError::NotFound {
                entity: "comment",
                id,
            }
        }
        error => CairnError::from(error),
    })
}

pub async fn delete(db: &LocalDb, id: &str) -> Result<(), CairnError> {
    let id = id.to_string();
    db.write(|conn| {
        let id = id.clone();
        Box::pin(async move {
            conn.execute("DELETE FROM comments WHERE id = ?1", params![id.as_str()])
                .await?;
            Ok(())
        })
    })
    .await
    .map_err(CairnError::from)
}

pub async fn append_issue_comment_db(
    dbs: &crate::db::DbState,
    project_key_upper: &str,
    issue_number: i32,
    content: String,
    source: &str,
    intent_id: Option<&str>,
) -> Result<(String, String, i32), String> {
    let project_key_upper = project_key_upper.to_string();
    let source = source.to_string();
    let stable_comment_id = intent_id.map(|id| format!("remote-intent-comment:{id}"));
    let owning_db = dbs.for_project(&project_key_upper).await;
    owning_db
        .write(|conn| {
            let project_key_upper = project_key_upper.clone();
            let content = content.clone();
            let source = source.clone();
            let stable_comment_id = stable_comment_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "
                        SELECT i.id
                        FROM issues i
                        JOIN projects p ON i.project_id = p.id
                        WHERE p.key = ?1 AND i.number = ?2
                        LIMIT 1
                        ",
                        params![project_key_upper.as_str(), issue_number],
                    )
                    .await?;
                let row = rows.next().await?.ok_or_else(|| {
                    DbError::Row(format!(
                        "Issue {}/{} not found",
                        project_key_upper, issue_number
                    ))
                })?;
                let issue_id = row.text(0)?;
                let comment_id = stable_comment_id.unwrap_or_else(|| ids::mint_child(&issue_id));
                let now = chrono::Utc::now().timestamp() as i32;
                let seq = next_issue_comment_seq(conn, &issue_id).await?;

                conn.execute(
                    "
                    INSERT OR IGNORE INTO comments (id, issue_id, content, source, created_at, seq)
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                    ",
                    params![
                        comment_id.as_str(),
                        issue_id.as_str(),
                        content.as_str(),
                        source.as_str(),
                        now,
                        seq
                    ],
                )
                .await?;

                let mut existing = conn
                    .query(
                        "SELECT issue_id, content, source, created_at FROM comments WHERE id=?1",
                        params![comment_id.as_str()],
                    )
                    .await?;
                let existing = existing.next().await?.ok_or_else(|| {
                    DbError::Row("comment missing after idempotent insert".into())
                })?;
                if existing.text(0)? != issue_id
                    || existing.text(1)? != content
                    || existing.text(2)? != source
                {
                    return Err(DbError::Row(format!(
                        "comment identity {comment_id} already exists with different content"
                    )));
                }
                let durable_created_at = existing.i64(3)? as i32;
                Ok((comment_id, issue_id, durable_created_at))
            })
        })
        .await
        .map_err(|e| {
            if e.to_string().contains("not found") {
                e.to_string()
            } else {
                format!("Failed to insert comment: {e}")
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn comment_sequence_addresses_are_scoped_to_the_issue() {
        let db = crate::storage::migrated_test_db("comment_addresses").await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'Project', 'alpha', '/tmp/comments', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
             VALUES ('a', 'p', 1, 'First', 'active', 1, 1),
                    ('b', 'p', 2, 'Second', 'active', 1, 1);
             INSERT INTO comments(id, issue_id, content, source, created_at, seq)
             VALUES ('ca', 'a', 'First comment', 'user', 1, 1),
                    ('cb', 'b', 'Second comment', 'user', 1, 1);",
        )
        .await
        .unwrap();

        for (issue, expected) in [("a", "ca"), ("b", "cb")] {
            let comment = by_issue_seq(&db, issue, 1).await.unwrap().unwrap();
            assert_eq!(comment.id, expected);
        }
        assert!(by_issue_seq(&db, "a", 2).await.unwrap().is_none());
    }
}
