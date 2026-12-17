//! `cairn://p/{project}/pull-requests`: the project's pull requests as Cairn's
//! `merge_requests` ledger records them, newest opened first.
//!
//! The ledger is what refresh, landing and the PR artifact already read, so a
//! listing never calls GitHub. State is Cairn's `status`, not GitHub's: a pull
//! request Cairn merged itself reads `merged` while GitHub reports it closed.

use cairn_common::query::QueryParam;
use cairn_core::internal::resource_support::paging::{
    record_end, sql_limit, sql_offset, ReadLimits, RecordPage,
};
use cairn_core::internal::resource_support::query::find_query_value;
use cairn_core::internal::storage::{LocalDb, RowExt};
use serde_json::{json, Value};
use std::fmt::Write as _;

const DEFAULT_LIMIT: usize = 50;
const MAX_LIMIT: usize = 1_000;
const ACCEPTED: &[&str] = &["state", "since", "until", "offset", "limit", "format"];

/// The filter every count and page shares. An empty `?2` is every state; the
/// bounds default to the whole range, so one statement serves every read.
const FILTER: &str = "mr.project_id = ?1 AND (?2 = '' OR mr.status = ?2) \
     AND mr.opened_at >= ?3 AND mr.opened_at <= ?4";

struct PullRequestRow {
    number: Option<i64>,
    url: Option<String>,
    state: String,
    github_state: Option<String>,
    opened_at: i64,
    merged_at: Option<i64>,
    closed_at: Option<i64>,
    changed_files: Option<i64>,
    additions: Option<i64>,
    deletions: Option<i64>,
    issue: Option<i64>,
    title: String,
    source_branch: String,
    target_branch: String,
}

fn state_filter(raw: Option<&str>) -> Result<&'static str, String> {
    match raw.map(str::trim) {
        None | Some("" | "all") => Ok(""),
        Some("open") => Ok("open"),
        Some("merged") => Ok("merged"),
        Some("closed") => Ok("closed"),
        Some(other) => Err(format!(
            "Unsupported state `{other}` for pull requests: give open, merged, closed or all"
        )),
    }
}

fn time_bound(params: &[QueryParam], key: &str, end_of_day: bool) -> Result<Option<i64>, String> {
    find_query_value(params, key)
        .map(|raw| {
            cairn_core::internal::clock::parse_time_bound(
                cairn_core::internal::clock::host(),
                key,
                raw.trim(),
                end_of_day,
            )
        })
        .transpose()
}

fn utc(seconds: i64) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::from_timestamp(seconds, 0)
}

fn utc_text(seconds: Option<i64>) -> String {
    seconds.and_then(utc).map_or_else(
        || "—".to_string(),
        |at| at.format("%Y-%m-%d %H:%M").to_string(),
    )
}

fn utc_json(seconds: Option<i64>) -> Value {
    seconds
        .and_then(utc)
        .map_or(Value::Null, |at| Value::String(at.to_rfc3339()))
}

fn issue_uri(project: &str, number: Option<i64>) -> Option<String> {
    number
        .and_then(|number| i32::try_from(number).ok())
        .map(|number| cairn_uri::build_issue_uri(project, number))
}

fn row_json(project: &str, row: &PullRequestRow) -> Value {
    json!({
        "number": row.number,
        "url": row.url,
        "state": row.state,
        "githubState": row.github_state,
        "openedAt": utc_json(Some(row.opened_at)),
        "mergedAt": utc_json(row.merged_at),
        "closedAt": utc_json(row.closed_at),
        "changedFiles": row.changed_files,
        "additions": row.additions,
        "deletions": row.deletions,
        "issue": issue_uri(project, row.issue),
        "title": row.title,
        "sourceBranch": row.source_branch,
        "targetBranch": row.target_branch,
    })
}

/// One table row. A title's pipes and line breaks would split the row, so
/// they are escaped and folded; everything else renders as recorded.
fn row_line(project: &str, row: &PullRequestRow) -> String {
    let number = match (row.number, &row.url) {
        (Some(number), Some(url)) => format!("[#{number}]({url})"),
        (Some(number), None) => format!("#{number}"),
        (None, _) => "—".to_string(),
    };
    let lines = match (row.additions, row.deletions) {
        (None, None) => "—".to_string(),
        (additions, deletions) => {
            format!("+{}/−{}", additions.unwrap_or(0), deletions.unwrap_or(0))
        }
    };
    let files = row
        .changed_files
        .map_or_else(|| "—".to_string(), |files| files.to_string());
    let issue = issue_uri(project, row.issue).unwrap_or_else(|| "—".to_string());
    let title = row
        .title
        .replace('|', "\\|")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    format!(
        "| {number} | {} | {} | {} | {files} | {lines} | {issue} | {title} |",
        row.state,
        utc_text(Some(row.opened_at)),
        utc_text(row.merged_at.or(row.closed_at)),
    )
}

/// One page of the project's pull requests under the read's filters.
pub(crate) async fn list_page(
    db: &LocalDb,
    project: &str,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<RecordPage, String> {
    if let Some(param) = params
        .iter()
        .find(|param| !ACCEPTED.contains(&param.key.as_str()))
    {
        return Err(format!(
            "Unsupported query parameter for pull requests: {} (accepted: {})",
            param.key,
            ACCEPTED.join(", ")
        ));
    }
    let json = match find_query_value(params, "format") {
        None => false,
        Some("json") => true,
        Some(other) => {
            return Err(format!(
                "Unsupported format `{other}`: give format=json, or omit format for Markdown"
            ))
        }
    };
    let state = state_filter(find_query_value(params, "state"))?;
    let since = time_bound(params, "since", false)?;
    let until = time_bound(params, "until", true)?;
    if let (Some(since), Some(until)) = (since, until) {
        if since > until {
            return Err("since is after until: no pull request was opened in that window".into());
        }
    }
    let requested = find_query_value(params, "limit")
        .map(|raw| {
            raw.trim()
                .parse::<usize>()
                .ok()
                .filter(|limit| *limit > 0)
                .ok_or_else(|| format!("limit is a whole number from 1 to {MAX_LIMIT}"))
        })
        .transpose()?;
    let limit = limits.limit(requested, DEFAULT_LIMIT, Some(MAX_LIMIT));
    let offset = match find_query_value(params, "offset") {
        None => 0,
        Some(raw) => raw.trim().parse::<usize>().map_err(|_| {
            format!("Invalid offset `{raw}`: give N pull requests to skip, or -N for the oldest N")
        })?,
    };

    let key = cairn_uri::canonical_project(project);
    let project_id = db
        .query_opt(
            "SELECT id FROM projects WHERE key = ?1",
            (key.clone(),),
            |row| row.text(0),
        )
        .await
        .map_err(|error| format!("Failed to load project: {error}"))?
        .ok_or_else(|| format!("No project found with key '{key}'"))?;
    let bounds = (
        project_id,
        state.to_string(),
        since.unwrap_or(i64::MIN),
        until.unwrap_or(i64::MAX),
    );
    let total = db
        .query_one(
            format!("SELECT COUNT(*) FROM merge_requests mr WHERE {FILTER}"),
            bounds.clone(),
            |row| row.i64(0),
        )
        .await
        .map_err(|error| format!("Failed to count pull requests: {error}"))?;
    let rows = db
        .query_all(
            format!(
                "SELECT mr.github_pr_number, mr.github_pr_url, mr.status, mr.github_state, \
                        mr.opened_at, mr.merged_at, mr.closed_at, mr.changed_files, \
                        mr.additions, mr.deletions, i.number, mr.title, \
                        mr.source_branch, mr.target_branch \
                 FROM merge_requests mr LEFT JOIN issues i ON i.id = mr.issue_id \
                 WHERE {FILTER} \
                 ORDER BY mr.opened_at DESC, mr.id DESC LIMIT ?5 OFFSET ?6"
            ),
            (
                bounds.0,
                bounds.1,
                bounds.2,
                bounds.3,
                sql_limit(limit),
                sql_offset(offset),
            ),
            |row| {
                Ok(PullRequestRow {
                    number: row.opt_i64(0)?,
                    url: row.opt_text(1)?,
                    state: row.text(2)?,
                    github_state: row.opt_text(3)?,
                    opened_at: row.i64(4)?,
                    merged_at: row.opt_i64(5)?,
                    closed_at: row.opt_i64(6)?,
                    changed_files: row.opt_i64(7)?,
                    additions: row.opt_i64(8)?,
                    deletions: row.opt_i64(9)?,
                    issue: row.opt_i64(10)?,
                    title: row.text(11)?,
                    source_branch: row.text(12)?,
                    target_branch: row.text(13)?,
                })
            },
        )
        .await
        .map_err(|error| format!("Failed to load pull requests: {error}"))?;

    let total = usize::try_from(total).unwrap_or(0);
    let page = |body: String, unit_ends: Option<Vec<usize>>| RecordPage {
        body,
        noun: "pull requests",
        offset,
        limit,
        shown: rows.len(),
        total: Some(total),
        more: false,
        prelude_lines: None,
        unit_ends,
        continue_at: None,
    };
    if json {
        let items: Vec<Value> = rows.iter().map(|row| row_json(&key, row)).collect();
        let body = serde_json::to_string(&items).map_err(|error| error.to_string())?;
        return Ok(page(body, None));
    }
    let mut out = format!(
        "# Pull requests: {key}\n\n{total} pull requests{}, newest opened first. \
         State is Cairn's record: one Cairn merged reads merged although GitHub says closed. \
         Times are UTC.\n\n",
        match state {
            "" => String::new(),
            state => format!(" {state}"),
        }
    );
    if rows.is_empty() {
        out.push_str("No pull requests match.\n");
        return Ok(page(out, Some(Vec::new())));
    }
    out.push_str("| PR | state | opened | resolved | files | +/− | issue | title |\n");
    out.push_str("|---|---|---|---|---|---|---|---|\n");
    let mut unit_ends = Vec::with_capacity(rows.len());
    for row in &rows {
        let _ = writeln!(out, "{}", row_line(&key, row));
        unit_ends.push(record_end(&out));
    }
    Ok(page(out, Some(unit_ends)))
}

#[cfg(test)]
#[path = "pull_requests_tests.rs"]
mod tests;
