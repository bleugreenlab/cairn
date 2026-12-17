//! The branch preview resources: a node's `cairn:~/preview`, an issue's
//! `cairn://p/{project}/{number}/preview`, and the project's
//! `cairn:@/previews`. Each fronts cairn-core `previews::lifecycle`; this
//! module resolves which branch an address names and renders what the
//! service reports. `docs/previews.md` is the design.

use crate::common::{
    find_node_job, lookup_project_by_key, node_branch, read_resource, resolve_issue_id,
};
use cairn_common::query::QueryParam;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::query::find_query_value;
use cairn_core::internal::storage::RowExt;
use cairn_core::previews::lifecycle::{self, PreviewError, PreviewView};
use cairn_core::previews::refresh::SeedRefreshStatus;
use cairn_uri::CairnResource;
use std::fmt::Write as _;

/// Log lines a Markdown read shows; `format=json` carries the whole tail.
const MARKDOWN_LOG_LINES: usize = 40;

/// The branch a preview address names, with what a new preview records
/// about who it is for.
pub(crate) struct PreviewTarget {
    pub(crate) project_id: String,
    pub(crate) branch: String,
    pub(crate) issue_id: Option<String>,
    pub(crate) job_id: Option<String>,
    /// The address itself, so a message can say exactly what to write.
    pub(crate) uri: String,
}

/// Resolve a node or issue preview address to its branch. A node's branch is
/// its job's; an issue's is the branch of its most recently created job that
/// has one.
pub(crate) async fn resolve_target(
    orch: &Orchestrator,
    resource: &CairnResource,
) -> Result<PreviewTarget, String> {
    let uri = resource.to_uri();
    match resource {
        CairnResource::NodePreview {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            let db = orch.db.for_project(project).await;
            let (project, node_id, number, exec_seq) =
                (project.clone(), node_id.clone(), *number, *exec_seq);
            let (project_id, issue_id, job_id, branch) = read_resource(&db, move |conn| {
                Box::pin(async move {
                    let job = find_node_job(conn, &project, number, exec_seq, &node_id).await?;
                    let branch = node_branch(conn, &job.id).await?;
                    let (context, issue_id) = resolve_issue_id(conn, &project, number).await?;
                    Ok((context.project_id, issue_id, job.id, branch))
                })
            })
            .await?;
            let branch = branch.ok_or_else(|| {
                format!("{uri} names a node with no branch yet, so there is nothing to preview.")
            })?;
            Ok(PreviewTarget {
                project_id,
                branch,
                issue_id: Some(issue_id),
                job_id: Some(job_id),
                uri,
            })
        }
        CairnResource::IssuePreview { project, number } => {
            let db = orch.db.for_project(project).await;
            let (project, number) = (project.clone(), *number);
            let (project_id, issue_id, current) = read_resource(&db, move |conn| {
                Box::pin(async move {
                    let (context, issue_id) = resolve_issue_id(conn, &project, number).await?;
                    let failed = |error: &dyn std::fmt::Display| {
                        format!("Failed to load the issue's branch: {error}")
                    };
                    let mut rows = conn
                        .query(
                            "SELECT id, branch FROM jobs WHERE issue_id = ?1 AND branch IS NOT NULL AND branch <> '' ORDER BY created_at DESC LIMIT 1",
                            (issue_id.as_str(),),
                        )
                        .await
                        .map_err(|error| failed(&error))?;
                    let current = match rows.next().await.map_err(|error| failed(&error))? {
                        Some(row) => Some((
                            row.text(0).map_err(|error| failed(&error))?,
                            row.text(1).map_err(|error| failed(&error))?,
                        )),
                        None => None,
                    };
                    Ok((context.project_id, issue_id, current))
                })
            })
            .await?;
            let (job_id, branch) = current.ok_or_else(|| {
                format!("{uri} names an issue with no branch yet, so there is nothing to preview.")
            })?;
            Ok(PreviewTarget {
                project_id,
                branch,
                issue_id: Some(issue_id),
                job_id: Some(job_id),
                uri,
            })
        }
        other => Err(format!("{} is not a branch preview", other.to_uri())),
    }
}

/// What a reader is told when the service refuses or cannot answer.
pub(crate) fn preview_error_text(error: PreviewError, uri: &str) -> String {
    match error {
        PreviewError::Refused(reason) => reason,
        PreviewError::NotFound { branch } => not_found_text(&branch, uri),
        PreviewError::Store(error) => format!("The preview record could not be read: {error}"),
    }
}

pub(crate) fn not_found_text(branch: &str, uri: &str) -> String {
    format!(
        "`{branch}` has no preview yet. Start one with \
         write({{changes:[{{target:\"{uri}\",mode:\"create\"}}]}}): it waits until the \
         preview is ready or has failed, then gives its URL to open in cairn:~/browser."
    )
}

/// `format=json` or Markdown; any other key is refused by name.
fn wants_json(params: &[QueryParam], resource: &str) -> Result<bool, String> {
    if let Some(param) = params.iter().find(|param| param.key != "format") {
        return Err(format!(
            "Unsupported query parameter for {resource}: {}",
            param.key
        ));
    }
    match find_query_value(params, "format") {
        None => Ok(false),
        Some("json") => Ok(true),
        Some(other) => Err(format!(
            "Unsupported format `{other}` for {resource}: expected format=json, or omit format for Markdown"
        )),
    }
}

/// Read a node's or issue's preview. A read is use: a live preview's idle
/// deadline moves out by it.
pub(crate) async fn read_preview(
    orch: &Orchestrator,
    resource: &CairnResource,
    params: &[QueryParam],
) -> Result<String, String> {
    let json = wants_json(params, "a branch preview")?;
    let target = resolve_target(orch, resource).await?;
    if let Err(error) = lifecycle::touch(orch, &target.project_id, &target.branch).await {
        tracing::warn!(branch = %target.branch, %error, "a preview read could not extend its idle deadline");
    }
    let view = lifecycle::get(orch, &target.project_id, &target.branch)
        .await
        .map_err(|error| preview_error_text(error, &target.uri))?;
    match (view, json) {
        (Some(view), true) => {
            serde_json::to_string_pretty(&view).map_err(|error| error.to_string())
        }
        (Some(view), false) => Ok(render_preview(&view)),
        (None, true) => {
            Ok(serde_json::json!({ "branch": target.branch, "state": null }).to_string())
        }
        (None, false) => Ok(not_found_text(&target.branch, &target.uri)),
    }
}

/// Read the project's previews, most recently used first.
pub(crate) async fn read_project_previews(
    orch: &Orchestrator,
    project: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    let json = wants_json(params, "project previews")?;
    let db = orch.db.for_project(project).await;
    let key = project.to_string();
    let context = read_resource(&db, move |conn| {
        Box::pin(async move { lookup_project_by_key(conn, &key).await })
    })
    .await?;
    let views = lifecycle::list(orch, &context.project_id)
        .await
        .map_err(|error| preview_error_text(error, &format!("cairn://p/{project}/previews")))?;
    if json {
        return serde_json::to_string_pretty(&views).map_err(|error| error.to_string());
    }
    let mut out = render_previews(project, &views);
    if let Some(refresh) = orch.seed_refresh.status().as_ref().and_then(refresh_phrase) {
        let _ = writeln!(out, "\nSeed: {refresh}.");
    }
    Ok(out)
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as u64)
}

/// `2d 3h`, `5h 12m`, `40m`.
fn age(ms: u64) -> String {
    let minutes = ms / 60_000;
    let (days, hours, minutes) = (minutes / 1440, minutes / 60 % 24, minutes % 60);
    match (days, hours) {
        (0, 0) => format!("{minutes}m"),
        (0, _) => format!("{hours}h {minutes}m"),
        _ => format!("{days}d {hours}h"),
    }
}

/// The installed runner's refresh as one phrase, while it owes one.
fn refresh_phrase(status: &SeedRefreshStatus) -> Option<String> {
    let because = status.owed_because?;
    let mut phrase = match status.owed_since_unix_ms {
        Some(since) => format!("refresh owed since {} ({})", when(since), because.phrase()),
        None => format!("refresh owed ({})", because.phrase()),
    };
    if let Some(reason) = &status.postponed {
        let _ = write!(phrase, "; postponed: {reason}");
    }
    if status.check_every_secs > 0 {
        let _ = write!(
            phrase,
            "; checked every {} min",
            (status.check_every_secs / 60).max(1)
        );
    }
    Some(phrase)
}

/// The seed a preview runs over: when it was built, how old it is now, and
/// the refresh the installed runner owes, if any.
fn seed_line(
    built_at: Option<u64>,
    refresh: Option<&SeedRefreshStatus>,
    now: u64,
) -> Option<String> {
    let built =
        built_at.map(|at| format!("built {} (age {})", when(at), age(now.saturating_sub(at))));
    let refresh = refresh.and_then(refresh_phrase);
    match (built, refresh) {
        (Some(built), Some(refresh)) => Some(format!("{built}; {refresh}")),
        (built, refresh) => built.or(refresh),
    }
}

fn when(unix_ms: u64) -> String {
    i64::try_from(unix_ms)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|at| at.format("%Y-%m-%d %H:%M:%S UTC").to_string())
        .unwrap_or_else(|| unix_ms.to_string())
}

fn seconds(ms: u64) -> String {
    format!("{:.1} s", ms as f64 / 1000.0)
}

fn short(commit: &str) -> &str {
    commit.get(..12).unwrap_or(commit)
}

fn route_url(url: &str, path: &str) -> String {
    format!("{}{}", url.trim_end_matches('/'), path)
}

/// One preview, as Markdown.
pub(crate) fn render_preview(view: &PreviewView) -> String {
    let mut out = format!("# Preview of `{}`\n\n", view.branch);
    let state = match (view.state.as_str(), view.failure_attribution.as_deref()) {
        ("failed", Some("branch")) => "failed, in the branch's own code".to_string(),
        ("failed", Some("cairn")) => "failed, in Cairn (not the branch's fault)".to_string(),
        (state, _) => state.to_string(),
    };
    let _ = writeln!(out, "- **State:** {state}");
    if let Some(url) = &view.url {
        let _ = writeln!(out, "- **URL:** {url}");
    }
    let runner = match view.runner_kind.as_str() {
        "branch" => "its own, built from this branch (the branch changes the backend)",
        _ => "shared, built from main (the branch changes only the UI)",
    };
    let _ = writeln!(out, "- **Runner:** {runner}");
    if let Some(commit) = &view.runner_commit {
        let _ = writeln!(out, "- **Runner commit:** `{}`", short(commit));
    }
    if let Some(commit) = &view.commit_id {
        let _ = writeln!(out, "- **Branch commit:** `{}`", short(commit));
    }
    if let Some(line) = seed_line(view.seed_built_at, view.seed_refresh.as_ref(), now_ms()) {
        let _ = writeln!(out, "- **Seed:** {line}");
    }
    let _ = writeln!(out, "- **Started:** {}", when(view.started_at));
    if let Some(at) = view.ready_at {
        let _ = writeln!(
            out,
            "- **Ready:** {} ({} after start)",
            when(at),
            seconds(at.saturating_sub(view.started_at))
        );
    }
    if let Some(at) = view.idle_deadline_unix_ms {
        let _ = writeln!(
            out,
            "- **Idle deadline:** {} (stops then unless opened, read or written before)",
            when(at)
        );
    }
    if let Some(at) = view.stopped_at {
        let reason = view.stop_reason.as_deref().unwrap_or("unknown");
        let _ = writeln!(out, "- **Stopped:** {} ({reason})", when(at));
    }

    if let Some(failure) = &view.failure {
        let _ = writeln!(out, "\n## Failure\n\n{}", failure.summary);
        for section in &failure.sections {
            let longest = section
                .body
                .split(|ch| ch != '`')
                .map(str::len)
                .max()
                .unwrap_or(0);
            let fence = "`".repeat(3.max(longest + 1));
            let _ = writeln!(
                out,
                "\n### {}\n\n{fence}text\n{}\n{fence}",
                section.header, section.body
            );
        }
    }

    if !view.routes.is_empty() {
        out.push_str("\n## Routes\n\n");
        for route in &view.routes {
            match &view.url {
                Some(url) => {
                    let _ = writeln!(out, "- {}: {}", route.label, route_url(url, &route.path));
                }
                None => {
                    let _ = writeln!(out, "- {}: `{}`", route.label, route.path);
                }
            }
        }
    }

    let timings = &view.timings;
    let rows: Vec<(String, u64)> = [
        (
            match timings.build_width {
                Some(width) => format!("runner build ({width} jobs)"),
                None => "runner build".to_string(),
            },
            timings.build_ms,
        ),
        ("dependency install".to_string(), timings.install_ms),
        ("Vite ready".to_string(), timings.vite_ready_ms),
        ("runner ready".to_string(), timings.runner_ready_ms),
    ]
    .into_iter()
    .filter_map(|(part, ms)| ms.map(|ms| (part, ms)))
    .collect();
    if !rows.is_empty() {
        out.push_str("\n## Timings\n\n| Part | Time |\n|---|---|\n");
        for (part, ms) in rows {
            let _ = writeln!(out, "| {part} | {} |", seconds(ms));
        }
    }

    if !view.log_tail.is_empty() {
        let skip = view.log_tail.len().saturating_sub(MARKDOWN_LOG_LINES);
        let _ = writeln!(
            out,
            "\n## Log (last {} lines)\n\n```text",
            view.log_tail.len() - skip
        );
        for line in &view.log_tail[skip..] {
            let _ = writeln!(out, "{line}");
        }
        out.push_str("```\n");
    }

    match (view.state.as_str(), &view.url) {
        ("ready", Some(url)) => {
            let _ = write!(
                out,
                "\nOpen it with write({{changes:[{{target:\"cairn:~/browser\",mode:\"create\",payload:{{url:\"{url}\"}}}}]}}).\n"
            );
        }
        ("building" | "starting", _) => {
            out.push_str("\nStill starting: write mode create again to wait for it.\n");
        }
        ("failed" | "stopped", _) => {
            out.push_str(
                "\nStart it again with write mode create, or mode patch {action:\"restart\"}.\n",
            );
        }
        _ => {}
    }
    out
}

fn render_previews(project: &str, views: &[PreviewView]) -> String {
    if views.is_empty() {
        return format!(
            "# Previews of {project}\n\nNo branch has a preview yet. Start one from a node on the branch with write({{changes:[{{target:\"cairn:~/preview\",mode:\"create\"}}]}}).\n"
        );
    }
    let mut out = format!(
        "# Previews of {project}\n\n| Branch | State | Runner | URL | Started |\n|---|---|---|---|---|\n"
    );
    for view in views {
        let state = match view.failure_attribution.as_deref() {
            Some(owner) if view.state == "failed" => format!("failed ({owner})"),
            _ => view.state.clone(),
        };
        let _ = writeln!(
            out,
            "| `{}` | {state} | {} | {} | {} |",
            view.branch,
            view.runner_kind,
            view.url.as_deref().unwrap_or(""),
            when(view.started_at)
        );
    }
    out.push_str("\nRead or drive one at its node's cairn:~/preview or its issue's /preview.\n");
    out
}

#[cfg(test)]
mod tests;
