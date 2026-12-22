use crate::common::{
    find_node_job, lookup_project_by_key, node_branch, read_resource, resolve_issue_id,
};
use cairn_common::query::QueryParam;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::query::find_query_value;
use cairn_core::previews::card::{self, PreviewCard, PreviewScreenshot};
use cairn_core::previews::screenshots;
use cairn_core_base::storage::RowExt;
use cairn_uri::CairnResource;
use serde::Serialize;
use std::fmt::Write as _;

pub(crate) struct PreviewTarget {
    pub(crate) project_id: String,
    pub(crate) project_key: String,
    pub(crate) number: i32,
    pub(crate) branch: String,
    pub(crate) issue_id: Option<String>,
    pub(crate) uri: String,
}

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
            let (key, node_id, number, exec_seq) =
                (project.clone(), node_id.clone(), *number, *exec_seq);
            let (project_id, issue_id, branch) = read_resource(&db, move |conn| {
                Box::pin(async move {
                    let job = find_node_job(conn, &key, number, exec_seq, &node_id).await?;
                    let branch = node_branch(conn, &job.id).await?;
                    let (context, issue_id) = resolve_issue_id(conn, &key, number).await?;
                    Ok((context.project_id, issue_id, branch))
                })
            })
            .await?;
            let branch = branch.ok_or_else(|| {
                format!("{uri} names a node with no branch yet, so it has no preview screenshots.")
            })?;
            Ok(PreviewTarget {
                project_id,
                project_key: project.clone(),
                number,
                branch,
                issue_id: Some(issue_id),
                uri,
            })
        }
        CairnResource::IssuePreview { project, number } => {
            let db = orch.db.for_project(project).await;
            let (key, number) = (project.clone(), *number);
            let (project_id, issue_id, branch) = read_resource(&db, move |conn| {
                Box::pin(async move {
                    let (context, issue_id) = resolve_issue_id(conn, &key, number).await?;
                    let failed = |error: &dyn std::fmt::Display| {
                        format!("Failed to load the issue's branch: {error}")
                    };
                    let mut rows = conn
                        .query(
                            "SELECT branch FROM jobs WHERE issue_id = ?1 AND branch IS NOT NULL AND branch <> '' ORDER BY created_at DESC LIMIT 1",
                            (issue_id.as_str(),),
                        )
                        .await
                        .map_err(|error| failed(&error))?;
                    let branch = match rows.next().await.map_err(|error| failed(&error))? {
                        Some(row) => Some(row.text(0).map_err(|error| failed(&error))?),
                        None => None,
                    };
                    Ok((context.project_id, issue_id, branch))
                })
            })
            .await?;
            let branch = branch.ok_or_else(|| {
                format!(
                    "{uri} names an issue with no branch yet, so it has no preview screenshots."
                )
            })?;
            Ok(PreviewTarget {
                project_id,
                project_key: project.clone(),
                number,
                branch,
                issue_id: Some(issue_id),
                uri,
            })
        }
        other => Err(format!(
            "{} is not a branch's preview screenshots",
            other.to_uri()
        )),
    }
}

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

pub(crate) async fn read_preview(
    orch: &Orchestrator,
    resource: &CairnResource,
    params: &[QueryParam],
) -> Result<String, String> {
    let json = wants_json(params, "a branch's preview screenshots")?;
    let target = resolve_target(orch, resource).await?;
    let card = card::card_for_branch(
        orch,
        &target.project_id,
        &target.branch,
        Some(i64::from(target.number)),
    )
    .await?;
    if json {
        return serde_json::to_string_pretty(&card).map_err(|error| error.to_string());
    }
    Ok(render_card(&card, &target.uri))
}

fn short(commit: &str) -> &str {
    commit.get(..12).unwrap_or(commit)
}

fn when(unix_ms: u64) -> String {
    i64::try_from(unix_ms)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|at| at.format("%Y-%m-%d %H:%M:%S UTC").to_string())
        .unwrap_or_else(|| unix_ms.to_string())
}

pub(crate) fn screenshot_facets(screenshot: &PreviewScreenshot) -> String {
    let mut facets = Vec::new();
    if let Some(scene) = &screenshot.scene {
        facets.push(format!("scene {scene}"));
    }
    if let Some(state) = &screenshot.state {
        facets.push(format!("state {state}"));
    }
    if let Some(theme) = &screenshot.theme {
        facets.push(format!("{theme} theme"));
    }
    if let Some(viewport) = &screenshot.viewport {
        facets.push(format!("{}×{}", viewport.width, viewport.height));
    }
    facets.join(" · ")
}

fn commit_line(screenshot: &PreviewScreenshot, head: Option<&str>) -> String {
    match (&screenshot.commit_id, head) {
        (None, _) => "no commit recorded".to_string(),
        (Some(commit), _) if screenshot.stale => format!(
            "`{}`, stale: the branch head is now `{}`",
            short(commit),
            head.map(short).unwrap_or("unknown")
        ),
        (Some(commit), Some(_)) => format!("`{}`, the current branch head", short(commit)),
        (Some(commit), None) => format!("`{}`", short(commit)),
    }
}

pub(crate) fn render_card(card: &PreviewCard, uri: &str) -> String {
    let mut out = format!("# Preview screenshots of `{}`\n\n", card.branch);
    if card.screenshots.is_empty() {
        let _ = writeln!(
            out,
            "No preview screenshots attached yet. Publish them from a committed tree with \
             `bun run screenshot <scene.tsx> --publish`, or \
             write({{changes:[{{target:\"{uri}\",mode:\"replace\",payload:{{screenshots:[{{label, pngBase64 | imageUri}}]}}}}]}})."
        );
        return out;
    }
    if let Some(head) = &card.head_commit_id {
        let _ = writeln!(out, "Branch head: `{}`\n", short(head));
    }
    for (index, screenshot) in card.screenshots.iter().enumerate() {
        let _ = writeln!(
            out,
            "## {}. {}\n\n![{}]({})\n",
            index + 1,
            screenshot.label,
            screenshot.label,
            screenshot.image_uri
        );
        let facets = screenshot_facets(screenshot);
        if !facets.is_empty() {
            let _ = writeln!(out, "- {facets}");
        }
        let _ = writeln!(
            out,
            "- Commit: {}",
            commit_line(screenshot, card.head_commit_id.as_deref())
        );
        let _ = writeln!(out, "- Published: {}", when(screenshot.captured_at));
        let _ = writeln!(out, "- id: `{}`\n", screenshot.id);
    }
    out.push_str(
        "Screenshots are evidence for the reviewer and never gate a merge. Republish with \
         `bun run screenshot <scene.tsx> --publish` after a new commit; remove entries with mode delete.\n",
    );
    out
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct BranchGallery {
    branch: String,
    issue_number: Option<i64>,
    count: usize,
    newest_at: u64,
    stale: usize,
}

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
    let summaries = screenshots::branches(&orch.db.local, &context.project_id).await?;
    let mut galleries = Vec::with_capacity(summaries.len());
    for summary in summaries {
        let head = screenshots::branch_head(orch, &context.project_id, &summary.branch)
            .await
            .ok();
        let stale = summary
            .commits
            .iter()
            .filter(|commit| screenshots::is_stale(commit.as_deref(), head.as_deref()))
            .count();
        let issue_number = match &summary.issue_id {
            Some(issue_id) => orch
                .db
                .local
                .query_opt(
                    "SELECT number FROM issues WHERE id = ?1",
                    (issue_id.clone(),),
                    |row| row.i64(0),
                )
                .await
                .ok()
                .flatten(),
            None => None,
        };
        galleries.push(BranchGallery {
            branch: summary.branch,
            issue_number,
            count: summary.count,
            newest_at: summary.newest_at,
            stale,
        });
    }
    if json {
        return serde_json::to_string_pretty(&galleries).map_err(|error| error.to_string());
    }
    Ok(render_galleries(project, &galleries))
}

fn render_galleries(project: &str, galleries: &[BranchGallery]) -> String {
    if galleries.is_empty() {
        return format!(
            "# Preview screenshots of {project}\n\nNo branch has preview screenshots yet. Publish them from a node on the branch with `bun run screenshot <scene.tsx> --publish`.\n"
        );
    }
    let mut out = format!(
        "# Preview screenshots of {project}\n\n| Branch | Issue | Screenshots | Stale | Published |\n|---|---|---|---|---|\n"
    );
    for gallery in galleries {
        let issue = gallery
            .issue_number
            .map(|number| format!("cairn://p/{project}/{number}/preview"))
            .unwrap_or_default();
        let _ = writeln!(
            out,
            "| `{}` | {issue} | {} | {} | {} |",
            gallery.branch,
            gallery.count,
            gallery.stale,
            when(gallery.newest_at)
        );
    }
    out.push_str("\nRead or change one at its node's cairn:~/preview or its issue's /preview.\n");
    out
}

#[cfg(test)]
mod tests;
