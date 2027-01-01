use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use futures_util::{stream, StreamExt};
use serde::Serialize;

// WHY: resolving 34 live branches took 3.5 s one at a time, 0.7 s at 8 and 0.6 s at 16.
const CONCURRENT_BRANCHES: usize = 8;

macro_rules! latest_plan_data {
    () => {
        "(SELECT a.data FROM artifacts a
           WHERE a.job_id = j.id AND a.output_name = 'plan'
           ORDER BY a.version DESC LIMIT 1)"
    };
}

// WHY: Issue executions take project ownership from their issue, not executions.project_id.
// Turso seeks both issue index columns only with status equality, not a status IN list.
const CANDIDATES_SQL: &str = concat!(
    "SELECT i.number, i.title, e.id, e.seq, e.status, j.id, j.branch, ",
    latest_plan_data!(),
    ", COALESCE(j.base_branch, (SELECT p.default_branch FROM projects p WHERE p.id = j.project_id), 'main'),
       j.parent_job_id IS NOT NULL
       FROM issues i INDEXED BY idx_issues_project_status
       CROSS JOIN executions e INDEXED BY idx_executions_active_issue ON e.issue_id = i.id
       CROSS JOIN jobs j ON j.execution_id = e.id
      WHERE i.project_id = ?1 AND i.number <> ?2
        AND i.status = ?3
        AND e.status IN ('running','paused','held')
        AND ",
    cairn_db::live_execution_sql!(),
    " AND (e.status <> 'held' OR (",
    cairn_db::gated_unreleased_sql!(),
    "))",
);

const EXECUTION_PLANS_SQL: &str = concat!(
    "SELECT ",
    latest_plan_data!(),
    " FROM jobs me JOIN jobs j ON j.execution_id = me.execution_id WHERE me.id = ?1
      UNION ALL
      SELECT ",
    latest_plan_data!(),
    " FROM jobs j WHERE j.id = ?1 AND j.execution_id IS NULL",
);

#[derive(Debug, Serialize)]
pub(super) struct Overlap {
    issue: String,
    title: String,
    execution: Option<i64>,
    status: String,
    branches: BTreeSet<String>,
    paths: BTreeSet<String>,
}

struct Candidate {
    number: i32,
    title: String,
    execution_id: String,
    execution: Option<i64>,
    status: String,
    job_id: String,
    branch: Option<String>,
    plan: Option<String>,
    base: String,
    is_task: bool,
}

async fn candidates(db: &LocalDb, project_id: String, number: i32) -> DbResult<Vec<Candidate>> {
    db.read(move |conn| {
        let project_id = project_id.clone();
        Box::pin(async move {
            let mut result = Vec::new();
            for status in ["active", "waiting"] {
                let mut rows = conn
                    .query(
                        CANDIDATES_SQL,
                        (project_id.as_str(), i64::from(number), status),
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    result.push(Candidate {
                        number: row.i64(0)? as i32,
                        title: row.text(1)?,
                        execution_id: row.text(2)?,
                        execution: row.opt_i64(3)?,
                        status: row.text(4)?,
                        job_id: row.text(5)?,
                        branch: row.opt_text(6)?,
                        plan: row.opt_text(7)?,
                        base: row.text(8)?,
                        is_task: row.i64(9)? != 0,
                    });
                }
            }
            Ok(result)
        })
    })
    .await
}

async fn execution_plan_paths(db: &LocalDb, job_id: &str) -> BTreeSet<String> {
    let job_id = job_id.to_owned();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn.query(EXECUTION_PLANS_SQL, (job_id,)).await?;
            let mut paths = BTreeSet::new();
            while let Some(row) = rows.next().await? {
                paths.extend(plan_paths(row.opt_text(0)?.as_deref()));
            }
            Ok(paths)
        })
    })
    .await
    .unwrap_or_default()
}

async fn branch_paths(orch: &Orchestrator, db: &LocalDb, job_id: &str) -> Vec<String> {
    let Ok(Some(range)) = cairn_core_base::diff::resolve_node_range(
        db,
        job_id,
        &orch.jj_binary_path,
        &orch.config_dir,
    )
    .await
    else {
        return Vec::new();
    };
    if range.target_head.is_none() || range.base_sha == range.tip_sha {
        return Vec::new();
    }
    tokio::task::spawn_blocking(move || {
        cairn_codec::diff::range_changed_paths(&range.store, &range.base_sha, &range.tip_sha)
            .unwrap_or_default()
    })
    .await
    .unwrap_or_default()
}

pub(super) async fn lookup(
    orch: &Orchestrator,
    db: &LocalDb,
    project: &str,
    number: i32,
    job_id: &str,
    shown_plan: Option<&str>,
) -> Vec<Overlap> {
    let mut paths = match shown_plan {
        Some(plan) => plan_paths(Some(plan)),
        None => execution_plan_paths(db, job_id).await,
    };
    paths.extend(branch_paths(orch, db, job_id).await);
    if paths.is_empty() {
        return Vec::new();
    }
    let Ok(project_id) = cairn_core_base::run_context::project_id_by_key(db, project).await else {
        return Vec::new();
    };
    let Ok(candidates) = candidates(db, project_id, number).await else {
        return Vec::new();
    };
    let resolved = stream::iter(branch_work(candidates))
        .map(|(candidate, resolve_branch)| async move {
            let changed = if resolve_branch {
                branch_paths(orch, db, &candidate.job_id).await
            } else {
                Vec::new()
            };
            (candidate, changed)
        })
        .buffered(CONCURRENT_BRANCHES)
        .collect::<Vec<_>>()
        .await;
    let mut overlaps = BTreeMap::new();
    for (candidate, changed) in resolved {
        add_overlap(&mut overlaps, project, &paths, candidate, changed);
    }
    overlaps.into_values().collect()
}

fn branch_work(mut candidates: Vec<Candidate>) -> impl Iterator<Item = (Candidate, bool)> {
    candidates.sort_by_key(|candidate| candidate.is_task);
    let mut seen = BTreeSet::new();
    candidates.into_iter().map(move |candidate| {
        let resolve = candidate.branch.as_ref().is_some_and(|branch| {
            seen.insert((
                candidate.execution_id.clone(),
                branch.clone(),
                candidate.base.clone(),
            ))
        });
        (candidate, resolve)
    })
}

fn add_overlap(
    overlaps: &mut BTreeMap<(i32, Option<i64>, String), Overlap>,
    project: &str,
    source_paths: &BTreeSet<String>,
    candidate: Candidate,
    branch_paths: Vec<String>,
) {
    let plan = plan_paths(candidate.plan.as_deref());
    let branch_hits = branch_paths
        .into_iter()
        .filter(|path| source_paths.contains(path))
        .collect::<Vec<_>>();
    let mut hits = plan.intersection(source_paths).peekable();
    if branch_hits.is_empty() && hits.peek().is_none() {
        return;
    }
    let entry = overlaps
        .entry((
            candidate.number,
            candidate.execution,
            candidate.execution_id,
        ))
        .or_insert_with(|| Overlap {
            issue: cairn_uri::build_issue_uri(project, candidate.number),
            title: candidate.title,
            execution: candidate.execution,
            status: candidate.status,
            branches: BTreeSet::new(),
            paths: BTreeSet::new(),
        });
    if !branch_hits.is_empty() {
        entry.branches.extend(candidate.branch);
    }
    entry.paths.extend(branch_hits);
    entry.paths.extend(hits.cloned());
}

fn plan_paths(data: Option<&str>) -> BTreeSet<String> {
    let Some(plan) = data.and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
    else {
        return BTreeSet::new();
    };
    let Some(markdown) = plan.get("content").and_then(serde_json::Value::as_str) else {
        return BTreeSet::new();
    };
    let mut paths = BTreeSet::new();
    let mut rest = markdown;
    while let Some((prose, opening)) = rest.split_once('`') {
        paths.extend(prose_paths(prose));
        let width = 1 + opening.bytes().take_while(|&b| b == b'`').count();
        let after_open = &opening[width - 1..];
        let closing = after_open.match_indices('`').find_map(|(at, _)| {
            let starts_run = at == 0 || after_open.as_bytes()[at - 1] != b'`';
            if !starts_run {
                return None;
            }
            let run_width = after_open[at..].bytes().take_while(|&b| b == b'`').count();
            (run_width == width).then_some(at)
        });
        let Some(at) = closing else {
            rest = after_open;
            continue;
        };
        paths.extend(path_reference(after_open[..at].trim(), true));
        rest = &after_open[at + width..];
    }
    paths.extend(prose_paths(rest));
    paths
}

fn prose_paths(text: &str) -> impl Iterator<Item = String> + '_ {
    text.split(|c: char| {
        c.is_whitespace() || matches!(c, '(' | ')' | '[' | ']' | '<' | '>' | ',' | '"')
    })
    .filter_map(|token| path_reference(token, false))
}

fn path_reference(token: &str, code: bool) -> Option<String> {
    let token = token.trim_matches(|c| matches!(c, '*' | '\'' | ';'));
    let (path, explicit) = match token.strip_prefix("file:") {
        Some(path) => (path, true),
        None => (token, false),
    };
    let path = path.strip_prefix("./").unwrap_or(path);
    let path = if code {
        path
    } else {
        path.trim_end_matches('.')
    };
    let path = path
        .rsplit_once(':')
        .filter(|(_, line)| !line.is_empty() && line.bytes().all(|b| b.is_ascii_digit()))
        .map_or(path, |(path, _)| path);
    let leaf = path.rsplit('/').next()?;
    if !(explicit || leaf.contains('.') && path.contains('/')) {
        return None;
    }
    if path.split('/').any(|part| {
        part.is_empty()
            || part == "."
            || part == ".."
            || part
                .chars()
                .any(|c| !(c.is_alphanumeric() || matches!(c, '_' | '-' | '.' | '+' | '@' | ' ')))
    }) || (!code && path.contains(' '))
    {
        return None;
    }
    Some(path.to_owned())
}

pub(super) fn render(overlaps: &[Overlap]) -> String {
    if overlaps.is_empty() {
        return String::new();
    }
    let mut out = String::from("\n## Overlapping active work\n\n");
    for overlap in overlaps {
        let title = overlap
            .title
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let title = title
            .replace('\\', "\\\\")
            .replace('[', "\\[")
            .replace(']', "\\]")
            .replace('<', "\\<")
            .replace('>', "\\>");
        let execution = overlap
            .execution
            .map_or_else(|| "execution".to_owned(), |seq| format!("execution {seq}"));
        let branches = overlap
            .branches
            .iter()
            .map(|branch| markdown_code(branch))
            .collect::<Vec<_>>();
        let branches = if branches.is_empty() {
            String::new()
        } else {
            format!("; {}", branches.join(", "))
        };
        let paths = overlap
            .paths
            .iter()
            .map(|path| markdown_code(path))
            .collect::<Vec<_>>();
        let _ = writeln!(
            out,
            "- [{title}]({}) ({execution}: {}{branches}): {}",
            overlap.issue,
            overlap.status,
            paths.join(", "),
        );
    }
    out
}

fn markdown_code(text: &str) -> String {
    let text = text.replace(['\r', '\n'], " ");
    let ticks = "`".repeat(1 + text.split(|c| c != '`').map(str::len).max().unwrap_or(0));
    if text.contains('`') || text.starts_with(' ') || text.ends_with(' ') {
        format!("{ticks} {text} {ticks}")
    } else {
        format!("{ticks}{text}{ticks}")
    }
}

#[cfg(test)]
mod tests;
