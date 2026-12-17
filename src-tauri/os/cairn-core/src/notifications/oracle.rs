//! The notification center as it was derived at read time, kept only as the
//! oracle the stored entries (`operator_notifications`, written by
//! `cairn_db::stored_status::notifications`) are tested against. One
//! derivation per kind; each reads its source rows and decides, from the row
//! alone, whether the cause is open now or when it resolved.
//!
//! It differs from the derivation it preserves in one deliberate way: there is
//! no 30 s settle for a failed turn. A failure an automatic recovery owes a
//! successor is never written as an entry, which is what the clock stood in
//! for (harness ruling, cairn://p/cairn/messages/cbbf4bc4).

use super::derive::{entry, issue_resolved_at, JobPlace, PLACE_COLUMNS, PLACE_JOINS};
use super::{
    NotificationKind, OperatorNotification, PermissionActionRequest, ProjectRef, RECENT_WINDOW_SECS,
};
use cairn_core_base::storage::{DbError, LocalDb, RowExt};
use cairn_db::turso::{params, Row};
use std::collections::{HashMap, HashSet};

fn db_error(error: DbError) -> String {
    error.to_string()
}

/// Every entry one project's sources derive at `now`, with dismissals applied,
/// exactly as [`super::read_project`] assembles the stored ones.
pub(crate) async fn derive_snapshot(
    db: &LocalDb,
    local: &LocalDb,
    holds: &super::HoldRegistry,
    project_id: &str,
    now: i64,
    dismissals: &HashMap<String, i64>,
) -> Result<Vec<OperatorNotification>, String> {
    let Some(key) = db
        .query_opt_text(
            "SELECT key FROM projects WHERE id = ?1",
            params![project_id.to_string()],
        )
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(Vec::new());
    };
    let project = ProjectRef {
        id: project_id.to_string(),
        key,
    };
    let since = now - RECENT_WINDOW_SECS;
    let mut entries = Vec::new();
    entries.extend(super::derive::operator_messages(local, &project, since).await?);
    entries.extend(questions(db, &project, since).await?);
    entries.extend(permissions(db, &project, since).await?);
    entries.extend(tenets(db, &project, since).await?);
    entries.extend(tenet_rewordings(db, &project, since).await?);
    entries.extend(pull_requests(db, &project, since).await?);
    entries.extend(agent_failures(db, &project, since).await?);
    entries.extend(awaiting_review(db, &project, now).await?);
    entries.extend(super::derive::holds(holds, &project));
    super::derive::attach_headlines(db, &project, &mut entries).await;
    Ok(super::finish(entries, dismissals, since))
}

/// Rows a kind reads: those open now, and those resolved inside the window.
async fn open_and_recent<T: Send + 'static>(
    db: &LocalDb,
    select: &str,
    open: &str,
    recent: &str,
    project_id: &str,
    since: i64,
    map: fn(&Row) -> Result<T, DbError>,
) -> Result<Vec<T>, String> {
    let mut rows = db
        .query_all(
            format!("{select} AND {open}"),
            params![project_id.to_string()],
            map,
        )
        .await
        .map_err(db_error)?;
    rows.extend(
        db.query_all(
            format!("{select} AND {recent}"),
            params![project_id.to_string(), since],
            map,
        )
        .await
        .map_err(db_error)?,
    );
    Ok(rows)
}

async fn questions(
    db: &LocalDb,
    project: &ProjectRef,
    since: i64,
) -> Result<Vec<OperatorNotification>, String> {
    let sql = format!(
        "SELECT p.id, p.run_id, p.questions, p.created_at, p.answered_at, p.withdrawn_at,
                {pending_question}, p.uri_segment, p.context, p.turn_id,
                {PLACE_COLUMNS}
           FROM prompts p
           JOIN runs r ON r.id = p.run_id
           JOIN jobs j ON j.id = COALESCE(p.job_id, r.job_id)
           LEFT JOIN turns pt ON pt.id = p.turn_id
           {PLACE_JOINS}
          WHERE j.project_id = ?1",
        pending_question = cairn_db::pending_question_sql!()
    );
    let rows = open_and_recent(
        db,
        &sql,
        "p.response IS NULL AND p.withdrawn_at IS NULL",
        "COALESCE(p.answered_at, p.withdrawn_at) >= ?2",
        &project.id,
        since,
        |row| {
            Ok((
                row.text(0)?,
                row.text(1)?,
                row.text(2)?,
                row.i64(3)?,
                row.opt_i64(4)?.or(row.opt_i64(5)?),
                row.opt_i64(6)?.unwrap_or(0) != 0,
                (row.opt_text(7)?, row.opt_text(8)?),
                JobPlace::read(row, 10)?,
            ))
        },
    )
    .await?;
    let mut shown = Vec::with_capacity(rows.len());
    for row in rows {
        if operators(db, "question", &row.0, row.7.job_id.as_deref()).await? {
            shown.push(row);
        }
    }
    Ok(shown
        .into_iter()
        .filter_map(
            |(id, run_id, questions, created_at, closed_at, current, (segment, context), place)| {
                let resolved_at = match closed_at {
                    Some(at) => Some(at),
                    None if current => place.issue_resolved_at(),
                    None => return None,
                };
                Some(super::derive::question_entry(
                    project,
                    &place,
                    super::derive::QuestionRow {
                        id,
                        run_id,
                        questions,
                        created_at,
                        segment,
                        context,
                    },
                    resolved_at,
                ))
            },
        )
        .collect())
}

async fn permissions(
    db: &LocalDb,
    project: &ProjectRef,
    since: i64,
) -> Result<Vec<OperatorNotification>, String> {
    let sql = format!(
        "SELECT pr.id, pr.run_id, pr.tool_use_id, pr.tool_name, pr.tool_input, pr.created_at,
                pr.status, pr.responded_at, {PLACE_COLUMNS}
           FROM permission_requests pr
           JOIN runs r ON r.id = pr.run_id
           JOIN jobs j ON j.id = COALESCE(pr.job_id, r.job_id)
           {PLACE_JOINS}
          WHERE j.project_id = ?1"
    );
    let rows = open_and_recent(
        db,
        &sql,
        cairn_db::pending_permission_card_sql!(),
        "pr.status <> 'pending' AND pr.responded_at >= ?2",
        &project.id,
        since,
        |row| {
            Ok((
                PermissionActionRequest {
                    id: row.text(0)?,
                    run_id: row.text(1)?,
                    tool_use_id: row.text(2)?,
                    tool_name: row.text(3)?,
                    tool_input: serde_json::from_str(&row.text(4)?)
                        .unwrap_or(serde_json::Value::Null),
                    created_at: row.i64(5)?,
                },
                row.text(6)?,
                row.opt_i64(7)?,
                JobPlace::read(row, 8)?,
            ))
        },
    )
    .await?;
    Ok(rows
        .into_iter()
        .filter_map(|(request, status, responded_at, place)| {
            let resolved_at = if status == "pending" {
                place.issue_resolved_at()
            } else {
                Some(responded_at?)
            };
            Some(super::derive::permission_entry(
                project,
                &place,
                request,
                resolved_at,
            ))
        })
        .collect())
}

async fn tenets(
    db: &LocalDb,
    project: &ProjectRef,
    since: i64,
) -> Result<Vec<OperatorNotification>, String> {
    let rows = open_and_recent(
        db,
        "SELECT number, statement, status, created_at, COALESCE(answered_at, updated_at)
           FROM tenets
          WHERE project_id = ?1",
        "status = 'proposed'",
        "status <> 'proposed' AND COALESCE(answered_at, updated_at) >= ?2",
        &project.id,
        since,
        |row| {
            Ok((
                row.i64(0)?,
                row.text(1)?,
                row.text(2)?,
                row.i64(3)?,
                row.i64(4)?,
            ))
        },
    )
    .await?;
    Ok(rows
        .into_iter()
        .map(|(number, statement, status, created_at, closed_at)| {
            super::derive::tenet_entry(
                project,
                number,
                &statement,
                created_at,
                (status != "proposed").then_some(closed_at),
            )
        })
        .collect())
}

/// Rewordings of approved tenets: open while awaiting, resolved when answered
/// or withdrawn. A revision that never went to the operator has no
/// `closed_at` and is no entry.
async fn tenet_rewordings(
    db: &LocalDb,
    project: &ProjectRef,
    since: i64,
) -> Result<Vec<OperatorNotification>, String> {
    let rows = open_and_recent(
        db,
        "SELECT t.number, r.revision, r.statement, r.created_at, r.closed_at
           FROM tenet_revisions r JOIN tenets t ON t.id = r.tenet_id
          WHERE r.project_id = ?1",
        "r.state = 'awaiting'",
        "r.closed_at IS NOT NULL AND r.closed_at >= ?2",
        &project.id,
        since,
        |row| {
            Ok((
                row.i64(0)?,
                row.i64(1)?,
                row.text(2)?,
                row.i64(3)?,
                row.opt_i64(4)?,
            ))
        },
    )
    .await?;
    Ok(rows
        .into_iter()
        .map(|(number, revision, statement, created_at, closed_at)| {
            super::derive::tenet_rewording_entry(
                project, number, revision, &statement, created_at, closed_at,
            )
        })
        .collect())
}

const PR_OPEN: &str = "mr.status = 'open'";
const PR_RECENT: &str = "mr.status <> 'open' AND COALESCE(mr.merged_at, mr.closed_at) >= ?2";

async fn pull_requests(
    db: &LocalDb,
    project: &ProjectRef,
    since: i64,
) -> Result<Vec<OperatorNotification>, String> {
    let sql = format!(
        "SELECT mr.id, mr.job_id, mr.title, mr.status, mr.merge_method, mr.opened_at,
                COALESCE(mr.merged_at, mr.closed_at),
                (SELECT a.output_name FROM artifacts a WHERE a.job_id = mr.job_id
                  ORDER BY a.created_at DESC, a.version DESC LIMIT 1),
                ar.uri_segment, ae.seq, pi.number, pi.status, pi.updated_at,
                {PLACE_COLUMNS}
           FROM merge_requests mr
           LEFT JOIN jobs j ON j.id = mr.job_id
           {PLACE_JOINS}
           LEFT JOIN action_runs ar ON ar.id = mr.job_id
           LEFT JOIN executions ae ON ae.id = ar.execution_id
           LEFT JOIN issues pi ON pi.id = mr.issue_id
          WHERE mr.project_id = ?1"
    );
    let rows = open_and_recent(db, &sql, PR_OPEN, PR_RECENT, &project.id, since, |row| {
        let place = match row.opt_text(13)? {
            Some(_) => Some(JobPlace::read(row, 13)?),
            None => None,
        };
        Ok((
            (
                row.text(0)?,
                row.text(1)?,
                row.text(2)?,
                row.text(3)?,
                row.text(4)?,
                row.i64(5)?,
                row.opt_i64(6)?,
            ),
            row.opt_text(7)?,
            (
                row.opt_text(8)?,
                row.opt_i64(9)?,
                row.opt_i64(10)?,
                row.opt_text(11)?,
                row.opt_i64(12)?,
            ),
            place,
        ))
    })
    .await?;
    Ok(rows
        .into_iter()
        .filter_map(
            |(
                (id, owner, title, status, merge_method, opened_at, closed_at),
                output_name,
                (action_segment, action_seq, number, issue_status, issue_updated_at),
                place,
            )| {
                let resolved_at = if status == "open" {
                    issue_resolved_at(issue_status.as_deref(), issue_updated_at)
                } else {
                    Some(closed_at?)
                };
                Some(super::derive::pr_entry(
                    project,
                    place.as_ref(),
                    super::derive::PrRow {
                        id,
                        owner,
                        title,
                        merge_method,
                        opened_at,
                        output_name,
                        action_segment,
                        action_seq,
                        issue_number: number,
                    },
                    resolved_at,
                ))
            },
        )
        .collect())
}

type FailedTurn = (String, String, i64, Option<i64>, JobPlace);

fn read_failed_turn(row: &Row) -> Result<FailedTurn, DbError> {
    Ok((
        row.text(0)?,
        row.text(1)?,
        row.i64(2)?,
        row.opt_i64(3)?,
        JobPlace::read(row, 4)?,
    ))
}

async fn agent_failures(
    db: &LocalDb,
    project: &ProjectRef,
    since: i64,
) -> Result<Vec<OperatorNotification>, String> {
    const FAILED_TURN: &str = "(t.state = 'failed' OR (t.state = 'interrupted' AND t.end_reason IN ('crash', 'provider_failure')))";
    const ENDING: &str =
        "CASE WHEN t.end_reason = 'provider_failure' THEN 'provider_failure' ELSE t.state END";
    let open_sql = format!(
        "SELECT t.id, {ENDING}, COALESCE(t.ended_at, t.updated_at), NULL,
                {PLACE_COLUMNS}
           FROM jobs j
           JOIN turns t ON t.id = j.current_turn_id
           {PLACE_JOINS}
          WHERE j.project_id = ?1 AND j.parent_job_id IS NULL AND {FAILED_TURN}"
    );
    let recent_sql = format!(
        "SELECT t.id, {ENDING}, COALESCE(t.ended_at, t.updated_at),
                (SELECT MIN(n.created_at) FROM turns n
                  WHERE n.job_id = t.job_id AND n.created_at > t.created_at),
                {PLACE_COLUMNS}
           FROM turns t
           JOIN jobs j ON j.id = t.job_id
           {PLACE_JOINS}
          WHERE t.created_at >= ?2
            AND j.project_id = ?1 AND j.parent_job_id IS NULL AND {FAILED_TURN}"
    );
    let mut rows = db
        .query_all(open_sql, params![project.id.clone()], read_failed_turn)
        .await
        .map_err(db_error)?;
    rows.extend(
        db.query_all(
            recent_sql,
            params![project.id.clone(), since],
            read_failed_turn,
        )
        .await
        .map_err(db_error)?,
    );
    let mut seen = HashSet::new();
    let mut shown = Vec::with_capacity(rows.len());
    for row in rows {
        if seen.insert(row.0.clone())
            && operators(db, "agent_failed", &row.0, row.4.job_id.as_deref()).await?
        {
            shown.push(row);
        }
    }
    Ok(shown
        .into_iter()
        .map(|(turn_id, ending, ended_at, next_turn_at, place)| {
            let resolved_at = next_turn_at.or(place.issue_resolved_at());
            super::derive::failure_entry(
                project,
                &place,
                &turn_id,
                &ending,
                None,
                None,
                ended_at,
                resolved_at,
            )
        })
        .collect())
}

/// Whether the operator is shown the `kind` entry from `source_id` on
/// `job_id`: its job reports to the operator, or the wake owed to a child
/// thread's parent instead fell back to him (tenet 1510).
async fn operators(
    db: &LocalDb,
    kind: &'static str,
    source_id: &str,
    job_id: Option<&str>,
) -> Result<bool, String> {
    let Some(job_id) = job_id else {
        return Ok(true);
    };
    let (source, job) = (source_id.to_string(), job_id.to_string());
    db.read(move |conn| {
        let (source, job) = (source.clone(), job.clone());
        Box::pin(async move {
            if cairn_db::lineage::reporting_line_conn(conn, &job).await?
                == cairn_db::lineage::ReportingLine::Operator
            {
                return Ok(true);
            }
            let mut rows = conn
                .query(
                    "SELECT 1 FROM parent_wakes
                      WHERE kind = ?1 AND source_id = ?2 AND state = 'fell_back'",
                    params![kind, source.as_str()],
                )
                .await?;
            Ok(rows.next().await?.is_some())
        })
    })
    .await
    .map_err(db_error)
}

async fn awaiting_review(
    db: &LocalDb,
    project: &ProjectRef,
    now: i64,
) -> Result<Vec<OperatorNotification>, String> {
    use crate::execution::approvals::{pending_approvals, ApprovalScope};
    let approvals = pending_approvals(db, ApprovalScope::Project(project.id.clone()))
        .await
        .map_err(db_error)?;
    let operator_issues = super::derive::operator_review_issues(
        db,
        approvals
            .iter()
            .map(|approval| approval.issue_id.clone())
            .collect(),
    )
    .await?;
    let vocabulary = crate::execution::gates::authoring::gate_vocabulary();
    Ok(approvals
        .into_iter()
        .filter(|approval| operator_issues.contains(&approval.issue_id))
        .map(|approval| {
            let key = match &approval.resurfaced_by {
                Some(condition) => format!("review:{}:{condition}", approval.artifact_id),
                None => format!("review:{}", approval.artifact_id),
            };
            let mut review = entry(
                project,
                key,
                NotificationKind::AwaitingReview,
                approval.pending_since,
                super::derive::review_summary(approval.issue_number, &approval.issue_title),
                approval.artifact_uri.clone(),
                None,
                None,
            );
            review.stale = approval.is_stale(now);
            review.deferred_until = approval
                .deferral
                .map(|deferral| super::derive::review_waits(&vocabulary, &deferral.until));
            review
        })
        .collect())
}
