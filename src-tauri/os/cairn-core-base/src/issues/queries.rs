use super::authorship::decode_issue_authorship;
use crate::storage::{DbResult, LocalDb, RowExt};
use cairn_db::{error::CairnError, turso::params};
use cairn_domain::{Issue, IssueAttention, IssueProgress, IssueStatus};
use std::sync::Arc;

pub const ISSUE_COLUMNS: &str = "id, project_id, number, title, description, status, progress,
    attention, priority, completed_at, dismissed_at, created_at, updated_at, model,
    merged_at, closed_at, parent_issue_id, parent_thread_id, author_principal_json,
    appearance_snapshot_json, done_at, done_artifact_uri, done_title";

/// [`ISSUE_COLUMNS`] with `description` read as NULL, in the same positions
/// so one row decoder serves both. The list never carries a description
/// (cairn's are 24 MB together); an issue's own read does.
pub const LIST_COLUMNS: &str = "id, project_id, number, title, NULL, status, progress,
    attention, priority, completed_at, dismissed_at, created_at, updated_at, model,
    merged_at, closed_at, parent_issue_id, parent_thread_id, author_principal_json,
    appearance_snapshot_json, done_at, done_artifact_uri, done_title";

/// `n` listed issues of a project (`?1`), the ids bound one per placeholder
/// so each is one seek on the `id` key. Read through `json_each`, Turso
/// reaches `issues` through `idx_issues_project_id` and walks the whole
/// project, whether the list is an `IN` subquery or the outer side of a join.
/// `+project_id` keeps the planner off `idx_issues_project_number`, which it
/// otherwise prefers to the `id` key.
pub fn ids_list_sql(n: usize) -> String {
    format!(
        "SELECT {LIST_COLUMNS} FROM issues WHERE +project_id = ? AND id IN ({})",
        cairn_db::sql::placeholders(n)
    )
}

/// The project an issue belongs to, for announcing a stored change to that
/// project's readers. An issue's project never changes.
pub async fn issue_project_conn(
    conn: &crate::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<Option<String>> {
    crate::storage::query_opt_text_conn(
        conn,
        "SELECT project_id FROM issues WHERE id = ?1",
        params![issue_id],
    )
    .await
}

/// Return only the rows that can contribute to the Nav/tray active projection.
///
/// Callers merge one bounded result from each open database and truncate the
/// global ordering. Keeping the visibility predicate and ordering in this one
/// query prevents the tray from developing a second definition of the Nav list.
pub async fn list_sidebar_active(
    db: &LocalDb,
    limit: usize,
) -> Result<Vec<cairn_domain::SidebarActiveIssue>, CairnError> {
    db.query_all(
        "SELECT p.id, p.name, i.number, i.title,
                CASE i.status WHEN 'active' THEN 0 ELSE 1 END
         FROM projects p
         JOIN issues i ON i.project_id = p.id
         WHERE p.hidden = 0
           AND NOT (p.is_workspace != 0 AND p.workspace_id != 'default')
           AND i.dismissed_at IS NULL
           AND i.status IN ('active', 'waiting')
         ORDER BY p.name ASC,
                  CASE i.status WHEN 'active' THEN 0 ELSE 1 END ASC,
                  i.number DESC
         LIMIT ?1",
        params![limit as i64],
        |row| {
            Ok(cairn_domain::SidebarActiveIssue {
                project_id: row.text(0)?,
                project_name: row.text(1)?,
                issue_number: row.i64(2)? as i32,
                issue_title: row.text(3)?,
                status_rank: row.i64(4)? as i32,
            })
        },
    )
    .await
    .map_err(CairnError::from)
}

/// Resolve the database that owns the issue with this `id`. An O(1) prefix parse,
/// fail-closed.
///
/// Delegates to [`crate::routing::routing_db_for_id`]: a bare (local)
/// issue id routes to the private database exactly as the prior `&db.local` path
/// did, while a `{team}~…` id routes to that team's open replica. Fail-closed — a
/// team-prefixed id whose replica is not open returns an error rather than
/// silently falling back to the private database (the CAIRN-2170 split-brain
/// class).
pub async fn owning_db_for_issue(
    dbs: &crate::db::DbState,
    issue_id: &str,
) -> Result<Arc<LocalDb>, CairnError> {
    crate::routing::routing_db_for_id(dbs, issue_id).await
}

pub fn issue_from_row(row: &cairn_db::turso::Row) -> DbResult<Issue> {
    let authorship = decode_issue_authorship(row.opt_text(18)?, row.opt_text(19)?)?;
    Ok(Issue {
        id: row.text(0)?,
        project_id: row.text(1)?,
        number: row.i64(2)? as i32,
        title: row.text(3)?,
        description: row.opt_text(4)?.unwrap_or_default(),
        status: row.text(5)?.parse().unwrap_or(IssueStatus::Backlog),
        progress: row.text(6)?.parse().unwrap_or(IssueProgress::Backlog),
        attention: row.text(7)?.parse().unwrap_or(IssueAttention::None),
        priority: row.opt_i64(8)?.unwrap_or(0) as i32,
        completed_at: row.opt_i64(9)?,
        dismissed_at: row.opt_i64(10)?,
        created_at: row.i64(11)?,
        updated_at: row.i64(12)?,
        author: authorship.map(|value| value.author),
        author_display: None,
        backend_override: row.opt_text(13)?,
        merged_at: row.opt_i64(14)?,
        closed_at: row.opt_i64(15)?,
        done_at: row.opt_i64(20)?,
        done_artifact_uri: row.opt_text(21)?,
        done_title: row.opt_text(22)?,
        parent_issue_id: row.opt_text(16)?,
        parent_thread_id: row.opt_text(17)?,
        held_executions: Vec::new(),
        wont_start_executions: Vec::new(),
        labels: Vec::new(),
    })
}

/// Finished issues leave the unbounded working set; failed and complete do not.
pub const FINISHED_STATUSES: &str = concat!("(", cairn_db::resolved_issue_statuses_sql!(), ")");
pub const FINISHED_AT: &str =
    "MAX(COALESCE(merged_at, 0), COALESCE(closed_at, 0), COALESCE(done_at, 0))";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IssueListCursor {
    pub finished_at: i64,
    pub number: i32,
}

impl std::str::FromStr for IssueListCursor {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let invalid = || "older must be a finished-at:number cursor".to_string();
        let (at, number) = value.split_once(':').ok_or_else(invalid)?;
        if at.is_empty()
            || number.is_empty()
            || !at.bytes().all(|b| b.is_ascii_digit())
            || !number.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(invalid());
        }
        let finished_at = at.parse::<i64>().map_err(|_| invalid())?;
        let number = number.parse::<i32>().map_err(|_| invalid())?;
        if number < 1 {
            return Err(invalid());
        }
        Ok(Self {
            finished_at,
            number,
        })
    }
}

#[derive(Debug, Clone)]
pub enum IssueListQuery {
    Head {
        limit: usize,
    },
    Older {
        cursor: IssueListCursor,
        limit: usize,
    },
    Ids(Vec<String>),
}

impl Default for IssueListQuery {
    fn default() -> Self {
        Self::Head { limit: 100 }
    }
}

#[derive(Debug, Default, Clone, serde::Serialize)]
pub struct FinishedTotals {
    pub merged: i64,
    pub closed: i64,
    pub done: i64,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IssueListPage<T> {
    pub issues: Vec<T>,
    pub older_cursor: Option<String>,
    pub finished_totals: FinishedTotals,
}

/// Select issue rows and pagination metadata on the caller's read snapshot.
pub async fn list_page_conn(
    conn: &crate::storage::TrackedConnection,
    project_id: &str,
    query: &IssueListQuery,
) -> DbResult<IssueListPage<Issue>> {
    let mut totals = FinishedTotals::default();
    let mut counts = conn.query(
    &format!("SELECT status, COUNT(*) FROM issues WHERE project_id = ?1 AND status IN {FINISHED_STATUSES} AND dismissed_at IS NULL GROUP BY status"),
    params![project_id],
).await?;
    while let Some(row) = counts.next().await? {
        match row.text(0)?.as_str() {
            "merged" => totals.merged = row.i64(1)?,
            "closed" => totals.closed = row.i64(1)?,
            "done" => totals.done = row.i64(1)?,
            _ => {}
        }
    }
    drop(counts);
    let mut issues = Vec::new();
    let mut older_cursor = None;
    if let IssueListQuery::Ids(ids) = query {
        use cairn_db::turso::Value as SqlValue;
        for chunk in ids.chunks(cairn_db::sql::IN_LIST_CHUNK) {
            let params = std::iter::once(SqlValue::Text(project_id.to_string()))
                .chain(chunk.iter().map(|id| SqlValue::Text(id.clone())))
                .collect::<Vec<_>>();
            let mut rows = conn.query(&ids_list_sql(chunk.len()), params).await?;
            while let Some(row) = rows.next().await? {
                issues.push(issue_from_row(&row)?);
            }
        }
        issues.sort_by_key(|issue| std::cmp::Reverse(issue.number));
    } else {
        if matches!(query, IssueListQuery::Head { .. }) {
            let mut rows = conn.query(
            &format!("SELECT {LIST_COLUMNS} FROM issues WHERE project_id = ?1 AND status NOT IN {FINISHED_STATUSES} AND dismissed_at IS NULL ORDER BY number DESC"),
            params![project_id],
        ).await?;
            while let Some(row) = rows.next().await? {
                issues.push(issue_from_row(&row)?);
            }
        }
        let (limit, cursor) = match query {
            IssueListQuery::Head { limit } => (*limit, None),
            IssueListQuery::Older { cursor, limit } => (*limit, Some(cursor)),
            IssueListQuery::Ids(_) => unreachable!(),
        };
        let limit = limit.clamp(1, 500);
        let predicate = cursor
            .map(|_| format!(" AND ({FINISHED_AT} < ?3 OR ({FINISHED_AT} = ?3 AND number < ?4))"))
            .unwrap_or_default();
        let sql = format!("SELECT {LIST_COLUMNS} FROM issues WHERE project_id = ?1 AND status IN {FINISHED_STATUSES} AND dismissed_at IS NULL{predicate} ORDER BY {FINISHED_AT} DESC, number DESC LIMIT ?2");
        let mut rows = if let Some(cursor) = cursor {
            conn.query(
                &sql,
                params![
                    project_id,
                    (limit + 1) as i64,
                    cursor.finished_at,
                    cursor.number
                ],
            )
            .await?
        } else {
            conn.query(&sql, params![project_id, (limit + 1) as i64])
                .await?
        };
        let mut finished = Vec::new();
        while let Some(row) = rows.next().await? {
            finished.push(issue_from_row(&row)?);
        }
        if finished.len() > limit {
            finished.truncate(limit);
            let last = finished.last().expect("nonempty finished page");
            debug_assert!(last.status.is_finished());
            let finished_at = last
                .merged_at
                .unwrap_or(0)
                .max(last.closed_at.unwrap_or(0))
                .max(last.done_at.unwrap_or(0));
            older_cursor = Some(format!("{finished_at}:{}", last.number));
        }
        issues.extend(finished);
    }
    Ok(IssueListPage {
        issues,
        older_cursor,
        finished_totals: totals,
    })
}
