//! The harness's merge-queue repairs: one row per ejected entry whose
//! confirmed ejection opened a `queue-fix` execution (docs/checks.md, "Merge
//! queue", "Harness: check-in, freeze and outcomes").
//!
//! A fix is opened once per ejected entry, with its execution id minted
//! before the execution launches, and settled once: `reentered` when its
//! repaired head checked back in, `escalated` when the harness or the queue
//! gave up and told the filer, `landed` when the issue's PR landed anyway, or
//! `withdrawn` when the issue or PR closed. At most one fix per issue is open
//! (`idx_merge_queue_fixes_one_open`). That open row is the one fact the
//! branch freeze's exemption, the run queue's seat exclusion, head-of-line
//! scoping and the budget sweep read. Identity and settlement are immutable,
//! which the table's triggers enforce.

use super::{DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::Value;

/// Where a fix stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FixState {
    Open,
    Reentered,
    Escalated,
    Landed,
    Withdrawn,
}

impl FixState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Reentered => "reentered",
            Self::Escalated => "escalated",
            Self::Landed => "landed",
            Self::Withdrawn => "withdrawn",
        }
    }

    pub fn parse(text: &str) -> DbResult<Self> {
        Ok(match text {
            "open" => Self::Open,
            "reentered" => Self::Reentered,
            "escalated" => Self::Escalated,
            "landed" => Self::Landed,
            "withdrawn" => Self::Withdrawn,
            other => {
                return Err(super::DbError::Row(format!(
                    "unreadable merge queue fix state {other:?}"
                )))
            }
        })
    }
}

/// A fix to open for an ejected entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewFix {
    pub entry_id: String,
    pub project_id: String,
    pub issue_id: String,
    pub incident_ref: Option<String>,
    /// `code_failure` or `merge_conflict`.
    pub ejection: String,
    pub landed_sha: String,
    pub original_head: String,
    pub diagnostics: String,
    /// The ejected entry's own round; its repair re-enters at the next.
    pub fix_round: i64,
    pub execution_id: String,
    pub opened_at_ms: i64,
    pub deadline_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueFix {
    pub entry_id: String,
    pub project_id: String,
    pub issue_id: String,
    pub incident_ref: Option<String>,
    pub ejection: String,
    pub landed_sha: String,
    pub original_head: String,
    pub diagnostics: String,
    pub fix_round: i64,
    pub execution_id: String,
    pub opened_at_ms: i64,
    pub deadline_ms: i64,
    pub state: FixState,
    pub reentry_entry_id: Option<String>,
    pub reason: Option<String>,
    pub settled_at_ms: Option<i64>,
    /// When the filer was told of the escalation. An escalated fix without it
    /// still owes the notice.
    pub notified_at_ms: Option<i64>,
}

const COLUMNS: &str = "entry_id, project_id, issue_id, incident_ref, ejection, landed_sha, \
     original_head, diagnostics, fix_round, execution_id, opened_at_ms, deadline_ms, state, \
     reentry_entry_id, reason, settled_at_ms, notified_at_ms";

fn map(row: &crate::turso::Row) -> DbResult<QueueFix> {
    Ok(QueueFix {
        entry_id: row.text(0)?,
        project_id: row.text(1)?,
        issue_id: row.text(2)?,
        incident_ref: row.opt_text(3)?,
        ejection: row.text(4)?,
        landed_sha: row.text(5)?,
        original_head: row.text(6)?,
        diagnostics: row.text(7)?,
        fix_round: row.i64(8)?,
        execution_id: row.text(9)?,
        opened_at_ms: row.i64(10)?,
        deadline_ms: row.i64(11)?,
        state: FixState::parse(&row.text(12)?)?,
        reentry_entry_id: row.opt_text(13)?,
        reason: row.opt_text(14)?,
        settled_at_ms: row.opt_i64(15)?,
        notified_at_ms: row.opt_i64(16)?,
    })
}

fn text(value: &str) -> Value {
    Value::Text(value.to_string())
}

fn opt_text(value: Option<&str>) -> Value {
    value.map_or(Value::Null, text)
}

async fn one(
    conn: &TrackedConnection,
    filter: &str,
    params: Vec<Value>,
) -> DbResult<Option<QueueFix>> {
    let mut rows = conn
        .query(
            format!("SELECT {COLUMNS} FROM merge_queue_fixes WHERE {filter} LIMIT 1"),
            params,
        )
        .await?;
    rows.next().await?.map(|row| map(&row)).transpose()
}

/// How opening a fix ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Opened {
    /// A new open fix; its execution is owed a launch.
    Inserted(QueueFix),
    /// This entry's fix already exists, in whatever state: a replayed
    /// ejection changes nothing.
    Existing(QueueFix),
    /// Another entry of the same issue has an open fix; nothing was written.
    IssueBusy(QueueFix),
    AttemptReplaced,
}

/// Open `new` in the caller's transaction. Idempotent on the ejected entry.
pub async fn open_conn(conn: &TrackedConnection, new: &NewFix) -> DbResult<Opened> {
    if let Some(existing) = get_conn(conn, &new.entry_id).await? {
        return Ok(Opened::Existing(existing));
    }
    if let Some(busy) = open_for_issue_conn(conn, &new.issue_id).await? {
        return Ok(Opened::IssueBusy(busy));
    }
    let mut replaced = conn
        .query(
            "SELECT 1 FROM merge_queue_entries m JOIN executions e ON e.id = m.execution_id \
             WHERE m.id = ?1 AND e.lifecycle IN ('superseded', 'withdrawn') LIMIT 1",
            vec![text(&new.entry_id)],
        )
        .await?;
    if replaced.next().await?.is_some() {
        return Ok(Opened::AttemptReplaced);
    }
    drop(replaced);
    conn.execute(
        "INSERT INTO merge_queue_fixes (entry_id, project_id, issue_id, incident_ref, ejection, \
         landed_sha, original_head, diagnostics, fix_round, execution_id, opened_at_ms, \
         deadline_ms, state) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, 'open')",
        vec![
            text(&new.entry_id),
            text(&new.project_id),
            text(&new.issue_id),
            opt_text(new.incident_ref.as_deref()),
            text(&new.ejection),
            text(&new.landed_sha),
            text(&new.original_head),
            text(&new.diagnostics),
            Value::Integer(new.fix_round),
            text(&new.execution_id),
            Value::Integer(new.opened_at_ms),
            Value::Integer(new.deadline_ms),
        ],
    )
    .await?;
    let inserted = get_conn(conn, &new.entry_id).await?.ok_or_else(|| {
        super::DbError::Row(format!(
            "merge queue fix {} vanished after insert",
            new.entry_id
        ))
    })?;
    super::merge_queue::announce_changed(conn, &new.project_id);
    Ok(Opened::Inserted(inserted))
}

pub async fn open(db: &LocalDb, new: &NewFix) -> DbResult<Opened> {
    let new = new.clone();
    db.write(move |conn| {
        let new = new.clone();
        Box::pin(async move { open_conn(conn, &new).await })
    })
    .await
}

pub async fn get_conn(conn: &TrackedConnection, entry_id: &str) -> DbResult<Option<QueueFix>> {
    one(conn, "entry_id = ?1", vec![text(entry_id)]).await
}

pub async fn get(db: &LocalDb, entry_id: &str) -> DbResult<Option<QueueFix>> {
    db.query_opt(
        format!("SELECT {COLUMNS} FROM merge_queue_fixes WHERE entry_id = ?1"),
        vec![text(entry_id)],
        map,
    )
    .await
}

/// The issue's open fix, if it has one.
pub async fn open_for_issue_conn(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<Option<QueueFix>> {
    one(
        conn,
        "issue_id = ?1 AND state = 'open'",
        vec![text(issue_id)],
    )
    .await
}

pub async fn open_for_issue(db: &LocalDb, issue_id: &str) -> DbResult<Option<QueueFix>> {
    db.query_opt(
        format!("SELECT {COLUMNS} FROM merge_queue_fixes WHERE issue_id = ?1 AND state = 'open'"),
        vec![text(issue_id)],
        map,
    )
    .await
}

/// The open fix `execution_id` is the repair of, if any.
pub async fn open_for_execution(db: &LocalDb, execution_id: &str) -> DbResult<Option<QueueFix>> {
    db.query_opt(
        format!(
            "SELECT {COLUMNS} FROM merge_queue_fixes WHERE execution_id = ?1 AND state = 'open'"
        ),
        vec![text(execution_id)],
        map,
    )
    .await
}

/// The fix `execution_id` is the repair of, in any state.
pub async fn for_execution_conn(
    conn: &TrackedConnection,
    execution_id: &str,
) -> DbResult<Option<QueueFix>> {
    one(
        conn,
        "execution_id = ?1 ORDER BY opened_at_ms DESC",
        vec![text(execution_id)],
    )
    .await
}

/// Every open fix, oldest first: what boot recovery relaunches and the
/// budget sweep reads.
pub async fn all_open(db: &LocalDb) -> DbResult<Vec<QueueFix>> {
    db.query_all(
        format!(
            "SELECT {COLUMNS} FROM merge_queue_fixes WHERE state = 'open' \
             ORDER BY opened_at_ms, entry_id"
        ),
        (),
        map,
    )
    .await
}

/// Every open fix whose deadline passed by `now_ms`.
pub async fn overdue(db: &LocalDb, now_ms: i64) -> DbResult<Vec<QueueFix>> {
    db.query_all(
        format!(
            "SELECT {COLUMNS} FROM merge_queue_fixes WHERE state = 'open' AND deadline_ms <= ?1 \
             ORDER BY deadline_ms, entry_id"
        ),
        vec![Value::Integer(now_ms)],
        map,
    )
    .await
}

/// Every escalated fix whose filer has not been told yet: what the sweep
/// tells again.
pub async fn unnotified_escalations(db: &LocalDb) -> DbResult<Vec<QueueFix>> {
    db.query_all(
        format!(
            "SELECT {COLUMNS} FROM merge_queue_fixes \
             WHERE state = 'escalated' AND notified_at_ms IS NULL ORDER BY settled_at_ms, entry_id"
        ),
        (),
        map,
    )
    .await
}

/// Record that the filer was told of `entry_id`'s escalation. Once only.
pub async fn mark_notified(db: &LocalDb, entry_id: &str, now_ms: i64) -> DbResult<()> {
    super::merge_queue::write_project_change(
        db,
        "UPDATE merge_queue_fixes SET notified_at_ms = ?2 \
         WHERE entry_id = ?1 AND notified_at_ms IS NULL",
        vec![text(entry_id), Value::Integer(now_ms)],
    )
    .await
    .map(drop)
}

/// How a fix settles.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settlement<'a> {
    pub state: FixState,
    pub reason: Option<&'a str>,
    pub reentry_entry_id: Option<&'a str>,
    pub now_ms: i64,
}

/// Settle `entry_id`'s fix in the caller's transaction, only from `open`.
/// Returns the settled row, or `None` when there was no open fix to settle
/// (absent, or settled already): exactly one settlement wins.
pub async fn settle_conn(
    conn: &TrackedConnection,
    entry_id: &str,
    settlement: &Settlement<'_>,
) -> DbResult<Option<QueueFix>> {
    let changed = conn
        .execute(
            "UPDATE merge_queue_fixes SET state = ?2, reason = ?3, reentry_entry_id = ?4, \
             settled_at_ms = ?5 WHERE entry_id = ?1 AND state = 'open'",
            vec![
                text(entry_id),
                text(settlement.state.as_str()),
                opt_text(settlement.reason),
                opt_text(settlement.reentry_entry_id),
                Value::Integer(settlement.now_ms),
            ],
        )
        .await?;
    if changed == 0 {
        return Ok(None);
    }
    let settled = get_conn(conn, entry_id).await?;
    if let Some(fix) = &settled {
        super::merge_queue::announce_changed(conn, &fix.project_id);
    }
    Ok(settled)
}

pub async fn settle(
    db: &LocalDb,
    entry_id: &str,
    state: FixState,
    reason: Option<&str>,
    now_ms: i64,
) -> DbResult<Option<QueueFix>> {
    let (entry_id, reason) = (entry_id.to_string(), reason.map(str::to_string));
    db.write(move |conn| {
        let (entry_id, reason) = (entry_id.clone(), reason.clone());
        Box::pin(async move {
            settle_conn(
                conn,
                &entry_id,
                &Settlement {
                    state,
                    reason: reason.as_deref(),
                    reentry_entry_id: None,
                    now_ms,
                },
            )
            .await
        })
    })
    .await
}

/// Settle the issue's open fix, if it has one.
pub async fn settle_open_for_issue(
    db: &LocalDb,
    issue_id: &str,
    state: FixState,
    reason: Option<&str>,
    now_ms: i64,
) -> DbResult<Option<QueueFix>> {
    let (issue_id, reason) = (issue_id.to_string(), reason.map(str::to_string));
    db.write(move |conn| {
        let (issue_id, reason) = (issue_id.clone(), reason.clone());
        Box::pin(async move {
            let Some(open) = open_for_issue_conn(conn, &issue_id).await? else {
                return Ok(None);
            };
            settle_conn(
                conn,
                &open.entry_id,
                &Settlement {
                    state,
                    reason: reason.as_deref(),
                    reentry_entry_id: None,
                    now_ms,
                },
            )
            .await
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn db() -> LocalDb {
        let db = super::super::migrated_test_db("merge_queue_fixes").await;
        db.execute(super::super::TEST_PROJECT_SQL, ())
            .await
            .unwrap();
        db
    }

    fn new(entry: &str, issue: &str) -> NewFix {
        NewFix {
            entry_id: entry.into(),
            project_id: "project".into(),
            issue_id: issue.into(),
            incident_ref: Some("incident".into()),
            ejection: "code_failure".into(),
            landed_sha: "landed".into(),
            original_head: "head".into(),
            diagnostics: "rust-tests on linux: Deterministic".into(),
            fix_round: 0,
            execution_id: format!("exec-{entry}"),
            opened_at_ms: 10,
            deadline_ms: 100,
        }
    }

    #[tokio::test]
    async fn a_fix_opens_once_per_entry_and_once_per_issue_and_settles_once() {
        let db = db().await;
        let Opened::Inserted(first) = open(&db, &new("e1", "i")).await.unwrap() else {
            panic!("the first ejection opens a fix");
        };
        assert_eq!(first.state, FixState::Open);
        assert_eq!(
            open(&db, &new("e1", "i")).await.unwrap(),
            Opened::Existing(first.clone()),
            "a replayed ejection changes nothing"
        );
        assert!(matches!(
            open(&db, &new("e2", "i")).await.unwrap(),
            Opened::IssueBusy(_)
        ));
        assert_eq!(
            open_for_execution(&db, "exec-e1").await.unwrap(),
            Some(first.clone())
        );
        assert_eq!(overdue(&db, 99).await.unwrap(), Vec::new());
        assert_eq!(overdue(&db, 100).await.unwrap(), vec![first.clone()]);

        let settled = settle(&db, "e1", FixState::Escalated, Some("budget_exceeded"), 120)
            .await
            .unwrap()
            .expect("the open fix settles");
        assert_eq!(
            (
                settled.state,
                settled.reason.as_deref(),
                settled.settled_at_ms
            ),
            (FixState::Escalated, Some("budget_exceeded"), Some(120))
        );
        assert_eq!(
            settle(&db, "e1", FixState::Reentered, None, 130)
                .await
                .unwrap(),
            None,
            "a settled fix does not settle again"
        );
        assert!(
            db.execute(
                "UPDATE merge_queue_fixes SET state = 'open' WHERE entry_id = 'e1'",
                ()
            )
            .await
            .is_err(),
            "a settled fix is never reopened"
        );
        assert!(
            db.execute(
                "UPDATE merge_queue_fixes SET execution_id = 'other' WHERE entry_id = 'e1'",
                ()
            )
            .await
            .is_err(),
            "a fix's identity is immutable"
        );
        assert_eq!(
            unnotified_escalations(&db).await.unwrap().len(),
            1,
            "an escalation owes its notice until it is marked"
        );
        mark_notified(&db, "e1", 125).await.unwrap();
        assert!(unnotified_escalations(&db).await.unwrap().is_empty());
        assert_eq!(open_for_issue(&db, "i").await.unwrap(), None);
        assert!(matches!(
            open(&db, &new("e2", "i")).await.unwrap(),
            Opened::Inserted(_)
        ));
    }
}
