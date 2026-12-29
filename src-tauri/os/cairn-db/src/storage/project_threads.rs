use super::{DbResult, LocalDb, RowExt, TrackedConnection};
use turso::params;

use cairn_uri::thread_name::ROOT_THREAD_NAME;

// WHY: thread ids are random, so rowid breaks a tie between threads born in one second.
// The root thread sorts last: a default recipient is a peer whenever there is one.
const OPEN_TOP_LEVEL_THREADS: &str = "FROM threads
     WHERE project_id = ?1 AND status != 'closed' AND parent_thread_id IS NULL
     ORDER BY name IN (?2), created_at, rowid";

pub async fn oldest_open_thread_conn(
    conn: &TrackedConnection,
    project_id: &str,
) -> DbResult<Option<(String, String)>> {
    let mut rows = conn
        .query(
            format!("SELECT id, name {OPEN_TOP_LEVEL_THREADS} LIMIT 1"),
            params![project_id, ROOT_THREAD_NAME],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| Ok((row.text(0)?, row.text(1)?)))
        .transpose()
}

// WHY: the audience of project-wide notices leaves out the root thread, whose chat is
// the operator's Home.
pub async fn open_top_level_threads_conn(
    conn: &TrackedConnection,
    project_id: &str,
) -> DbResult<Vec<String>> {
    let mut rows = conn
        .query(
            format!("SELECT id, name {OPEN_TOP_LEVEL_THREADS}"),
            params![project_id, ROOT_THREAD_NAME],
        )
        .await?;
    let mut threads = Vec::new();
    while let Some(row) = rows.next().await? {
        if row.text(1)? != ROOT_THREAD_NAME {
            threads.push(row.text(0)?);
        }
    }
    Ok(threads)
}

pub async fn is_open_top_level_thread_conn(
    conn: &TrackedConnection,
    thread_id: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM threads
             WHERE id = ?1 AND status != 'closed' AND parent_thread_id IS NULL",
            params![thread_id],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

impl LocalDb {
    pub async fn oldest_open_thread(&self, project_id: &str) -> DbResult<Option<(String, String)>> {
        let project_id = project_id.to_string();
        self.read(move |conn| {
            let project_id = project_id.clone();
            Box::pin(async move { oldest_open_thread_conn(conn, &project_id).await })
        })
        .await
    }

    pub async fn open_top_level_threads(&self, project_id: &str) -> DbResult<Vec<String>> {
        let project_id = project_id.to_string();
        self.read(move |conn| {
            let project_id = project_id.clone();
            Box::pin(async move { open_top_level_threads_conn(conn, &project_id).await })
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::migrated_test_db;

    #[tokio::test]
    async fn the_audience_is_open_top_level_threads_of_the_project_only() {
        let db = migrated_test_db("project-threads").await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, repository_id,
                                   created_at, updated_at, is_workspace)
             VALUES ('p', 'default', 'Proj', 'proj', '/tmp/proj', 'p', 1, 1, 0),
                    ('q', 'default', 'Other', 'other', '/tmp/other', 'q', 1, 1, 0);
             INSERT INTO threads (id, project_id, name, status, parent_thread_id, created_at, updated_at)
             VALUES ('t-general', 'p', 'general', 'active', NULL, 1, 1),
                    ('t-devops', 'p', 'devops', 'active', NULL, 2, 2),
                    ('t-old', 'p', 'old', 'closed', NULL, 0, 0),
                    ('t-kid', 'p', 'kid', 'active', 't-general', 3, 3),
                    ('q-x', 'q', 'x', 'active', NULL, 0, 0);",
        )
        .await
        .unwrap();
        assert_eq!(
            db.open_top_level_threads("p").await.unwrap(),
            ["t-general", "t-devops"],
            "closed threads, child threads and other projects' threads are not in it"
        );
        assert_eq!(
            db.oldest_open_thread("p").await.unwrap(),
            Some(("t-general".to_string(), "general".to_string()))
        );
        let member = |id: &'static str| {
            let db = &db;
            async move {
                db.read(move |conn| {
                    Box::pin(async move { is_open_top_level_thread_conn(conn, id).await })
                })
                .await
                .unwrap()
            }
        };
        db.execute_script(
            "INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
             VALUES ('t-root', 'p', 'root', 'active', 0, 0), ('q-root', 'q', 'root', 'active', 0, 0);
             UPDATE threads SET status = 'closed' WHERE id = 'q-x';",
        )
        .await
        .unwrap();
        assert_eq!(
            db.open_top_level_threads("p").await.unwrap(),
            ["t-general", "t-devops"],
            "project-wide notices leave out the root thread"
        );
        assert_eq!(
            db.oldest_open_thread("p").await.unwrap(),
            Some(("t-general".to_string(), "general".to_string())),
            "a peer is the default recipient even when root is older"
        );
        assert_eq!(
            db.oldest_open_thread("q").await.unwrap(),
            Some(("q-root".to_string(), "root".to_string())),
            "root is the default recipient when it is alone"
        );
        assert!(member("t-devops").await);
        assert!(!member("t-old").await);
        assert!(!member("t-kid").await);
    }
}
