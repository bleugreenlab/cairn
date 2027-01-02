use cairn_checks::status::lane::NodeCheckState;
use cairn_core_base::storage::{LocalDb, RowExt};
use serde_json::json;

use super::store::{self, Outgoing};
use cairn_core::execution::checks_status::node_check_statuses;
use cairn_core::internal::orchestrator::Orchestrator;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Checks {
    Unsettled,
    Green,
    Failing,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PullRequest {
    pub id: String,
    pub url: Option<String>,
    pub title: String,
    pub job_id: String,
    pub head: String,
    pub open: bool,
    pub checks: Checks,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    pub number: i64,
    pub title: String,
    pub status: String,
    pub generation: i64,
    pub attached_at: i64,
    pub execution: Option<i64>,
    pub plan_confirmed: Option<bool>,
    pub pull_request: Option<PullRequest>,
    pub report: Option<String>,
}

pub(super) const REPORT_CHARS: usize = 50_000;

fn finished_with(title: &str, report: Option<&str>) -> String {
    let Some(report) = report.map(str::trim).filter(|report| !report.is_empty()) else {
        return format!("Finished: {title}");
    };
    match report.char_indices().nth(REPORT_CHARS) {
        Some((end, _)) => format!(
            "Finished: {title}\n\nThis report is cut to its first {REPORT_CHARS} characters. The rest is in Cairn.\n\n{}",
            &report[..end]
        ),
        None => format!("Finished: {title}\n\n{report}"),
    }
}

fn linked(text: String, pull_request: Option<&PullRequest>) -> String {
    match pull_request.and_then(|pull_request| pull_request.url.as_deref()) {
        Some(url) => format!("{text}\n\n{url}"),
        None => text,
    }
}

const FINAL: &str = "final:";

pub fn current(progress: &Progress) -> Outgoing {
    let outgoing = phase(progress);
    Outgoing {
        progress: !outgoing.dedupe_key.starts_with(FINAL),
        ..outgoing
    }
}

// WHY: only the current phase is told, never each one passed. A session attached late, or one
// Cairn catches up on after a restart, gets one accurate line instead of a burst of stale ones.
fn phase(progress: &Progress) -> Outgoing {
    let number = progress.number;
    let title = progress
        .title
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let pull_request = progress.pull_request.as_ref();
    let finished = |status: &str| format!("{FINAL}{number}:{status}:{}", progress.generation);
    match progress.status.as_str() {
        "merged" => {
            return Outgoing::response(
                finished("merged"),
                linked(format!("Merged: {title}"), pull_request),
            )
            .major()
        }
        "done" => {
            let body = finished_with(&title, progress.report.as_deref());
            return Outgoing::response(finished("done"), body).major();
        }
        "closed" => {
            return Outgoing::response(
                finished("closed"),
                linked(format!("Closed without merging: {title}"), pull_request),
            )
            .major()
        }
        _ => {}
    }
    let run = progress.execution.unwrap_or_default();
    if progress.status == "failed" {
        return Outgoing::error(
            format!("failed:{number}:{run}"),
            linked(format!("Work stopped on an error: {title}"), pull_request),
        )
        .major();
    }
    if let Some(pull_request) = pull_request.filter(|pull_request| pull_request.open) {
        let at = |phase: &str| format!("{phase}:{}:{}", pull_request.id, pull_request.head);
        return match pull_request.checks {
            Checks::Failing => Outgoing::thought(
                at("checks-failing"),
                linked(
                    "Working through a failing check.".into(),
                    Some(pull_request),
                ),
            ),
            Checks::Green => Outgoing::thought(
                at("checks-green"),
                linked("Checks are green; in review.".into(), Some(pull_request)),
            ),
            Checks::Unsettled => Outgoing {
                dedupe_key: format!("pull-request:{}", pull_request.id),
                content: json!({
                    "type": "action",
                    "action": "Opened a pull request",
                    "parameter": pull_request.title,
                    "result": pull_request.url,
                }),
                major: true,
                progress: true,
                ephemeral: false,
            },
        };
    }
    match (progress.plan_confirmed, progress.execution) {
        (Some(true), _) => Outgoing::thought(
            format!("plan-confirmed:{number}:{run}"),
            "The plan is settled; building it.",
        ),
        (Some(false), _) => {
            Outgoing::thought(format!("plan-ready:{number}:{run}"), "A plan is ready.")
        }
        (None, Some(run)) => Outgoing::thought(
            format!("started:{number}:{run}"),
            format!("Work has started: {title}"),
        ),
        (None, None) => Outgoing::thought(
            format!("attached:{number}:{}", progress.attached_at),
            format!("Tracking this in Cairn: {title}"),
        ),
    }
}

#[derive(Debug, Clone)]
struct Watched {
    session_id: String,
    project_id: String,
    issue_id: String,
    attached_at: i64,
}

async fn watched(db: &LocalDb) -> Result<Vec<Watched>, String> {
    db.query_all(
        "SELECT s.id, s.project_id, s.issue_id, COALESCE(s.attached_at, s.created_at)
           FROM linear_sessions s
           JOIN project_linear_connections c ON c.project_id = s.project_id
            AND c.client_id = s.client_id AND c.organization_id = s.organization_id
           JOIN issues i ON i.id = s.issue_id
          WHERE c.status IN ('connected', 'needs_sign_in')
            AND NOT EXISTS (
                SELECT 1 FROM linear_outbound o
                 WHERE o.session_id = s.id
                   AND o.dedupe_key = 'final:' || i.number || ':' || i.status || ':' || i.resolution_generation)",
        (),
        |row| {
            Ok(Watched {
                session_id: row.text(0)?,
                project_id: row.text(1)?,
                issue_id: row.text(2)?,
                attached_at: row.i64(3)?,
            })
        },
    )
    .await
    .map_err(|error| error.to_string())
}

async fn checks(orch: &Orchestrator, job_id: &str) -> Checks {
    let statuses = node_check_statuses(orch, job_id).await.unwrap_or_default();
    let any = |state: NodeCheckState| statuses.iter().any(|status| status.state == state);
    if any(NodeCheckState::Failed) {
        Checks::Failing
    } else if any(NodeCheckState::Running)
        || any(NodeCheckState::Pending)
        || any(NodeCheckState::Unverified)
        || !any(NodeCheckState::Passed)
    {
        Checks::Unsettled
    } else {
        Checks::Green
    }
}

async fn progress(orch: &Orchestrator, watched: &Watched) -> Result<Option<Progress>, String> {
    let db = &orch.db.local;
    let text = |error: cairn_core_base::storage::DbError| error.to_string();
    let issue_id = watched.issue_id.clone();
    let Some((number, title, status, generation)) = db
        .query_opt(
            "SELECT number, title, status, resolution_generation FROM issues WHERE id = ?1",
            (issue_id.clone(),),
            |row| Ok((row.i64(0)?, row.text(1)?, row.text(2)?, row.i64(3)?)),
        )
        .await
        .map_err(text)?
    else {
        return Ok(None);
    };
    let execution = db
        .query_opt(
            "SELECT e.id, e.seq FROM executions e
              WHERE e.issue_id = ?1 AND e.lifecycle = 'canonical'
                AND EXISTS (SELECT 1 FROM jobs j WHERE j.execution_id = e.id AND j.started_at IS NOT NULL)
              ORDER BY e.seq DESC LIMIT 1",
            (issue_id.clone(),),
            |row| Ok((row.text(0)?, row.i64(1)?)),
        )
        .await
        .map_err(text)?;
    let plan_confirmed = match &execution {
        Some((execution_id, _)) => db
            .query_opt(
                "SELECT a.confirmed FROM jobs j JOIN artifacts a ON a.job_id = j.id
                  WHERE j.execution_id = ?1 AND a.artifact_type = 'plan'
                  ORDER BY a.created_at DESC, a.version DESC LIMIT 1",
                (execution_id.clone(),),
                |row| Ok(row.i64(0)? != 0),
            )
            .await
            .map_err(text)?,
        None => None,
    };
    let mut pull_request = db
        .query_opt(
            "SELECT m.id, m.github_pr_url, m.title, COALESCE(a.parent_job_id, m.job_id),
                    COALESCE(m.head_sha, ''), m.status
               FROM merge_requests m LEFT JOIN action_runs a ON a.id = m.job_id
              WHERE m.issue_id = ?1 ORDER BY m.opened_at DESC LIMIT 1",
            (issue_id,),
            |row| {
                Ok(PullRequest {
                    id: row.text(0)?,
                    url: row.opt_text(1)?,
                    title: row.text(2)?,
                    job_id: row.text(3)?,
                    head: row.text(4)?,
                    open: row.text(5)? == "open",
                    checks: Checks::Unsettled,
                })
            },
        )
        .await
        .map_err(text)?;
    if let Some(pull_request) = pull_request.as_mut().filter(|found| found.open) {
        pull_request.checks = checks(orch, &pull_request.job_id).await;
    }
    let report = if status == "done" {
        cairn_core::execution::report_resolution::confirmed_report(db, &watched.issue_id)
            .await?
            .map(|report| {
                cairn_common::security::Sanitizer::exact()
                    .text(&report)
                    .into_owned()
            })
    } else {
        None
    };
    Ok(Some(Progress {
        number,
        title,
        status,
        generation,
        attached_at: watched.attached_at,
        execution: execution.map(|(_, seq)| seq),
        plan_confirmed,
        pull_request,
        report,
    }))
}

pub async fn reconcile(orch: &Orchestrator) -> Result<(), String> {
    let db = &orch.db.local;
    let mut queued = false;
    for watched in watched(db).await? {
        let Some(progress) = progress(orch, &watched).await? else {
            continue;
        };
        let outgoing = current(&progress);
        queued |= store::enqueue(db, &watched.project_id, &watched.session_id, outgoing).await?;
    }
    if queued {
        orch.linear.notify_outbound();
    }
    Ok(())
}
