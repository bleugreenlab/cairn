use crate::storage::{DbResult, LocalDb, RowExt};
use turso::params;

const MAX_ROWS: usize = 20;
const FILE_HISTORY_SQL: &str = "
    SELECT fc.status, fc.additions, fc.deletions, fc.created_at,
           i.number, i.title, p.key, mr.github_pr_number, mr.github_pr_url,
           CASE WHEN ?3 IS NOT NULL AND EXISTS (
             SELECT 1 FROM artifacts a WHERE a.output_name = 'plan' AND a.job_id = j.id
           ) THEN e.seq END, j.uri_segment
    FROM file_changes fc
    CROSS JOIN jobs j ON j.id = fc.job_id
    CROSS JOIN issues i ON i.id = j.issue_id
    CROSS JOIN projects p ON p.id = i.project_id
    LEFT JOIN merge_requests mr ON mr.job_id = j.id
    LEFT JOIN executions e ON e.id = j.execution_id AND ?3 IS NOT NULL
    WHERE fc.file_path = ?1 AND fc.created_at >= ?2
      AND (?3 IS NULL OR +i.project_id = ?3)
    ORDER BY fc.created_at DESC, fc.id DESC
    LIMIT ?4";

#[derive(Debug, PartialEq, Eq)]
pub struct FileIssueHistoryRow {
    pub status: String,
    pub additions: Option<i64>,
    pub deletions: Option<i64>,
    pub created_at: i64,
    pub issue_number: i32,
    pub issue_title: String,
    pub project_key: String,
    pub pr_number: Option<i64>,
    pub pr_url: Option<String>,
    pub plan_node: Option<(i32, String)>,
}

pub async fn for_file(db: &LocalDb, file_path: &str) -> DbResult<Vec<FileIssueHistoryRow>> {
    lookup(db, file_path, i64::MIN, None, MAX_ROWS).await
}

pub async fn recent_for_project(
    db: &LocalDb,
    project_id: &str,
    file_path: &str,
    since: i64,
    limit: usize,
) -> DbResult<Vec<FileIssueHistoryRow>> {
    lookup(db, file_path, since, Some(project_id), limit.min(MAX_ROWS)).await
}

async fn lookup(
    db: &LocalDb,
    file_path: &str,
    since: i64,
    project_id: Option<&str>,
    limit: usize,
) -> DbResult<Vec<FileIssueHistoryRow>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let path = file_path.trim_start_matches("./").trim_start_matches('/');
    let binds = params![path, since, project_id, limit as i64];
    db.read(move |conn| {
        Box::pin(async move {
            let mut rows = conn.query(FILE_HISTORY_SQL, binds).await?;
            let mut history = Vec::new();
            while let Some(row) = rows.next().await? {
                history.push(FileIssueHistoryRow {
                    status: row.text(0)?,
                    additions: row.opt_i64(1)?,
                    deletions: row.opt_i64(2)?,
                    created_at: row.i64(3)?,
                    issue_number: row.i64(4)? as i32,
                    issue_title: row.text(5)?,
                    project_key: row.text(6)?,
                    pr_number: row.opt_i64(7)?,
                    pr_url: row.opt_text(8)?,
                    plan_node: row
                        .opt_i64(9)?
                        .zip(row.opt_text(10)?)
                        .and_then(|(seq, node)| i32::try_from(seq).ok().map(|seq| (seq, node))),
                });
            }
            Ok(history)
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{migrated_test_db, plan_has_sort, query_plan, TEST_PROJECT_SQL};

    #[tokio::test]
    async fn recent_provenance_seeks_the_path_and_time_range_and_returns_project_rows() {
        let db = migrated_test_db("file-history").await;
        db.execute_script(format!(
            "{TEST_PROJECT_SQL}
             INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('other', 'default', 'Other', 'other', '/tmp/other', 1, 1);
             INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
             VALUES ('one', 'project', 1, 'First', 1, 1),
                    ('foreign', 'other', 2, 'Foreign', 1, 1),
                    ('two', 'project', 3, 'Second', 1, 1);
             INSERT INTO jobs (id, project_id, issue_id, status, created_at, updated_at)
             VALUES ('j1', 'project', 'one', 'complete', 1, 1),
                    ('j2', 'other', 'foreign', 'complete', 1, 1),
                    ('j3', 'project', 'two', 'complete', 1, 1);
             INSERT INTO file_changes (id, job_id, file_path, status, additions, deletions, created_at)
             VALUES ('old', 'j1', 'src/lib.rs', 'added', 5, 0, 9),
                    ('cutoff', 'j1', 'src/lib.rs', 'modified', 1, 0, 10),
                    ('recent', 'j3', 'src/lib.rs', 'modified', 4, 2, 11),
                    ('overlap', 'j2', 'src/lib.rs', 'modified', 2, 0, 12),
                    ('different', 'j3', 'src/main.rs', 'added', 6, 0, 13);
             INSERT INTO merge_requests
                 (id, job_id, project_id, issue_id, title, source_branch, target_branch,
                  opened_at, updated_at, github_pr_number, github_pr_url)
             VALUES ('mr', 'j3', 'project', 'two', 'Second', 'topic', 'main',
                      1, 1, 42, 'https://example.com/pull/42');"
        ))
        .await
        .unwrap();

        let all = for_file(&db, "src/lib.rs").await.unwrap();
        assert_eq!(
            all.iter().map(|r| r.created_at).collect::<Vec<_>>(),
            [12, 11, 10, 9]
        );
        let recent = recent_for_project(&db, "project", "./src/lib.rs", 10, 2)
            .await
            .unwrap();
        assert_eq!(recent, all[1..3]);
        assert_eq!(recent[0].pr_number, Some(42));
        assert_eq!(
            recent[0].pr_url.as_deref(),
            Some("https://example.com/pull/42")
        );
        assert_eq!(recent[1].pr_number, None);
        assert_eq!(
            recent_for_project(&db, "project", "src/lib.rs", 10, 1)
                .await
                .unwrap(),
            recent[..1]
        );

        let plan = query_plan(
            &db,
            FILE_HISTORY_SQL,
            vec![
                turso::Value::Text("src/lib.rs".into()),
                turso::Value::Integer(10),
                turso::Value::Text("project".into()),
                turso::Value::Integer(2),
            ],
        )
        .await;
        assert!(
            plan.contains("idx_file_changes_path_recency") && plan.contains("created_at>=?"),
            "{plan}"
        );
        assert!(!plan_has_sort(&plan), "{plan}");
    }
}
