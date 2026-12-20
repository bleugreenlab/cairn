use super::{DbResult, LocalDb, RowExt};
use crate::turso::params;
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone)]
pub struct Source {
    pub fork_commit: String,
    pub issue_id: Option<String>,
}

pub async fn record_sources(
    db: &LocalDb,
    contribution_id: &str,
    sources: &[Source],
) -> DbResult<()> {
    let id = contribution_id.to_owned();
    let sources = sources.to_vec();
    db.exclusive(move |conn| {
        let id = id.clone();
        let sources = sources.clone();
        Box::pin(async move { record_sources_conn(conn, &id, &sources).await })
    })
    .await
}

pub(crate) async fn record_sources_conn(
    conn: &super::TrackedConnection,
    contribution_id: &str,
    sources: &[Source],
) -> DbResult<()> {
    for source in sources {
        conn.execute(
            "INSERT INTO upstream_contribution_sources (contribution_id, fork_commit, issue_id)
             VALUES (?1, ?2, ?3) ON CONFLICT(contribution_id, fork_commit) DO NOTHING",
            params![
                contribution_id.to_owned(),
                source.fork_commit.to_ascii_lowercase(),
                source.issue_id.clone()
            ],
        )
        .await?;
    }
    Ok(())
}

fn source(row: &crate::turso::Row) -> DbResult<Source> {
    Ok(Source {
        fork_commit: row.text(0)?,
        issue_id: row.opt_text(1)?,
    })
}

pub async fn sources(db: &LocalDb, contribution_id: &str) -> DbResult<Vec<Source>> {
    db.query_all(
        "SELECT fork_commit, issue_id FROM upstream_contribution_sources
         WHERE contribution_id=?1 ORDER BY fork_commit",
        (contribution_id.to_owned(),),
        source,
    )
    .await
}

// A reference belongs to the issue, not to any individual landing.
pub(super) const OWED_REFERENCE: &str = "s.issue_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM upstream_contribution_sources done WHERE done.contribution_id=c.id
     AND done.issue_id=s.issue_id AND done.referenced_state=c.state)";

pub async fn owed_reference_issues(db: &LocalDb, contribution_id: &str) -> DbResult<Vec<String>> {
    db.query_all(
        format!(
            "SELECT DISTINCT s.issue_id FROM upstream_contribution_sources s
             JOIN upstream_contributions c ON c.id=s.contribution_id
             WHERE c.id=?1 AND {OWED_REFERENCE} ORDER BY s.issue_id"
        ),
        (contribution_id.to_owned(),),
        |r| r.text(0),
    )
    .await
}

pub async fn record_reference(
    db: &LocalDb,
    contribution_id: &str,
    issue: &str,
    state: &str,
) -> DbResult<()> {
    db.execute(
        "UPDATE upstream_contribution_sources SET referenced_state=?3
         WHERE contribution_id=?1 AND issue_id=?2",
        params![contribution_id, issue, state],
    )
    .await?;
    Ok(())
}

pub(super) const UNMARKED: &str = "NOT EXISTS (
    SELECT 1 FROM fork_landing_upstreams m WHERE m.project_id=c.project_id
     AND m.fork_commit=s.fork_commit AND m.cleared_at_ms IS NULL)";

pub async fn unmarked_sources(db: &LocalDb, contribution_id: &str) -> DbResult<Vec<Source>> {
    db.query_all(
        format!(
            "SELECT s.fork_commit, s.issue_id FROM upstream_contribution_sources s
                JOIN upstream_contributions c ON c.id=s.contribution_id
                WHERE c.id=?1 AND {UNMARKED} ORDER BY s.fork_commit"
        ),
        (contribution_id.to_owned(),),
        source,
    )
    .await
}

pub async fn contributions_with_unmarked_sources(
    db: &LocalDb,
    project_id: &str,
    upstream: &str,
) -> DbResult<Vec<String>> {
    db.query_all(
        format!(
            "SELECT DISTINCT c.id FROM upstream_contributions c
                JOIN upstream_contribution_sources s ON s.contribution_id=c.id
                WHERE c.project_id=?1 AND c.upstream_full_name=?2 COLLATE NOCASE
                  AND {UNMARKED} ORDER BY c.id"
        ),
        (project_id.to_owned(), upstream.to_owned()),
        |r| r.text(0),
    )
    .await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    Record,
    PatchId,
    CombinedPatchId,
    Manual,
}

impl Method {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Record => "record",
            Self::PatchId => "patch_id",
            Self::CombinedPatchId => "combined_patch_id",
            Self::Manual => "manual",
        }
    }
}

pub struct NewMark<'a> {
    pub project_id: &'a str,
    pub fork_commit: &'a str,
    pub issue_id: Option<&'a str>,
    pub contribution_id: Option<&'a str>,
    pub upstream_full_name: &'a str,
    pub upstream_sha: &'a str,
    pub method: Method,
    pub evidence: &'a str,
    pub marked_by: &'a str,
    pub marked_at_ms: i64,
}

#[derive(Debug, Clone)]
pub struct Mark {
    pub id: String,
    pub fork_commit: String,
    pub upstream_sha: String,
    pub method: String,
    pub evidence: String,
    pub marked_by: String,
    pub marked_at_ms: i64,
    pub cleared_at_ms: Option<i64>,
    pub cleared_by: Option<String>,
    pub cleared_reason: Option<String>,
}

const MARK_COLUMNS: &str = "id, fork_commit, upstream_sha, method, evidence, marked_by,
                            marked_at_ms, cleared_at_ms, cleared_by, cleared_reason";

fn mark(row: &crate::turso::Row) -> DbResult<Mark> {
    Ok(Mark {
        id: row.text(0)?,
        fork_commit: row.text(1)?,
        upstream_sha: row.text(2)?,
        method: row.text(3)?,
        evidence: row.text(4)?,
        marked_by: row.text(5)?,
        marked_at_ms: row.i64(6)?,
        cleared_at_ms: row.opt_i64(7)?,
        cleared_by: row.opt_text(8)?,
        cleared_reason: row.opt_text(9)?,
    })
}

pub async fn mark_upstreamed(db: &LocalDb, mark: NewMark<'_>) -> DbResult<bool> {
    let changed = db
        .execute(
            "INSERT INTO fork_landing_upstreams
         (id, project_id, fork_commit, issue_id, contribution_id, upstream_full_name, upstream_sha,
          method, evidence, marked_by, marked_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
         ON CONFLICT(project_id, fork_commit) WHERE cleared_at_ms IS NULL DO NOTHING",
            params![
                uuid::Uuid::new_v4().to_string(),
                mark.project_id.to_owned(),
                mark.fork_commit.to_ascii_lowercase(),
                mark.issue_id.map(str::to_owned),
                mark.contribution_id.map(str::to_owned),
                mark.upstream_full_name.to_owned(),
                mark.upstream_sha.to_ascii_lowercase(),
                mark.method.as_str().to_owned(),
                mark.evidence.to_owned(),
                mark.marked_by.to_owned(),
                mark.marked_at_ms
            ],
        )
        .await?;
    Ok(changed > 0)
}

/// Clear the exact mark the caller read, not a later mark on the same landing.
pub async fn clear_manual_mark(
    db: &LocalDb,
    project_id: &str,
    id: &str,
    principal: &str,
    reason: &str,
    now: i64,
) -> DbResult<bool> {
    Ok(db
        .execute(
            "UPDATE fork_landing_upstreams SET cleared_at_ms=?3, cleared_by=?4, cleared_reason=?5
         WHERE project_id=?1 AND id=?2 AND method='manual' AND cleared_at_ms IS NULL",
            params![
                project_id.to_owned(),
                id.to_owned(),
                now,
                principal.to_owned(),
                reason.to_owned()
            ],
        )
        .await?
        > 0)
}

pub async fn live_mark(db: &LocalDb, project_id: &str, commit: &str) -> DbResult<Option<Mark>> {
    db.query_opt(
        format!(
            "SELECT {MARK_COLUMNS} FROM fork_landing_upstreams
                 WHERE project_id=?1 AND fork_commit=?2 AND cleared_at_ms IS NULL"
        ),
        (project_id.to_owned(), commit.to_ascii_lowercase()),
        mark,
    )
    .await
}

pub async fn live_marks(
    db: &LocalDb,
    project_id: &str,
    commits: &[String],
) -> DbResult<HashMap<String, Mark>> {
    if commits.is_empty() {
        return Ok(HashMap::new());
    }
    let commits: HashSet<_> = commits.iter().map(String::as_str).collect();
    Ok(db
        .query_all(
            format!(
                "SELECT {MARK_COLUMNS} FROM fork_landing_upstreams
                 WHERE project_id=?1 AND cleared_at_ms IS NULL"
            ),
            (project_id.to_owned(),),
            mark,
        )
        .await?
        .into_iter()
        .filter(|m| commits.contains(m.fork_commit.as_str()))
        .map(|m| (m.fork_commit.clone(), m))
        .collect())
}

pub async fn live_counts(db: &LocalDb, project_id: &str) -> DbResult<Vec<(String, i64)>> {
    db.query_all(
        "SELECT method, count(*) FROM fork_landing_upstreams
         WHERE project_id=?1 AND cleared_at_ms IS NULL GROUP BY method ORDER BY method",
        (project_id.to_owned(),),
        |r| Ok((r.text(0)?, r.i64(1)?)),
    )
    .await
}

pub async fn recent_manual(db: &LocalDb, project_id: &str) -> DbResult<Vec<Mark>> {
    db.query_all(
        format!(
            "SELECT {MARK_COLUMNS} FROM fork_landing_upstreams
                 WHERE project_id=?1 AND method='manual' ORDER BY marked_at_ms DESC, id LIMIT 10"
        ),
        (project_id.to_owned(),),
        mark,
    )
    .await
}

#[derive(Debug, Clone)]
pub struct Cursor {
    pub upstream_branch: String,
    pub scanned_through: String,
    pub scanned_at_ms: i64,
}

pub async fn cursor(db: &LocalDb, project_id: &str) -> DbResult<Option<Cursor>> {
    db.query_opt(
        "SELECT upstream_branch, scanned_through, scanned_at_ms
         FROM upstream_ledger_cursors WHERE project_id=?1",
        (project_id.to_owned(),),
        |r| {
            Ok(Cursor {
                upstream_branch: r.text(0)?,
                scanned_through: r.text(1)?,
                scanned_at_ms: r.i64(2)?,
            })
        },
    )
    .await
}

/// Landing commits and combined `base..head` ranges compared through the cursor.
pub async fn coverage(db: &LocalDb, project_id: &str) -> DbResult<HashSet<String>> {
    Ok(db
        .query_all(
            "SELECT compared FROM upstream_ledger_coverage WHERE project_id=?1",
            (project_id.to_owned(),),
            |r| r.text(0),
        )
        .await?
        .into_iter()
        .collect())
}

/// Move the cursor and its coverage together, so a reader never pairs a tip
/// with a coverage set that was not compared through it.
pub async fn advance_cursor(
    db: &LocalDb,
    project_id: &str,
    cursor: &Cursor,
    covered: &[String],
    uncovered: &[String],
) -> DbResult<()> {
    let project_id = project_id.to_owned();
    let cursor = cursor.clone();
    let covered = covered.to_vec();
    let uncovered = uncovered.to_vec();
    db.exclusive(move |conn| {
        let (project_id, cursor) = (project_id.clone(), cursor.clone());
        let (covered, uncovered) = (covered.clone(), uncovered.clone());
        Box::pin(async move {
            conn.execute(
                "INSERT INTO upstream_ledger_cursors (project_id, upstream_branch, scanned_through, scanned_at_ms)
                 VALUES (?1, ?2, ?3, ?4) ON CONFLICT(project_id) DO UPDATE SET
                 upstream_branch=excluded.upstream_branch, scanned_through=excluded.scanned_through,
                 scanned_at_ms=excluded.scanned_at_ms",
                params![project_id.clone(), cursor.upstream_branch,
                    cursor.scanned_through, cursor.scanned_at_ms],
            ).await?;
            for compared in uncovered {
                conn.execute(
                    "DELETE FROM upstream_ledger_coverage WHERE project_id=?1 AND compared=?2",
                    params![project_id.clone(), compared],
                )
                .await?;
            }
            for compared in covered {
                conn.execute(
                    "INSERT INTO upstream_ledger_coverage (project_id, compared) VALUES (?1, ?2)
                     ON CONFLICT(project_id, compared) DO NOTHING",
                    params![project_id.clone(), compared],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
}
