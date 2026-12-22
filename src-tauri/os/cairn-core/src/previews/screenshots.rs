use std::path::Path;

use cairn_db::turso::params;
use serde::Serialize;

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, LocalDb, RowExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Viewport {
    pub width: u32,
    pub height: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Screenshot {
    pub id: String,
    pub label: String,
    pub scene: Option<String>,
    pub state: Option<String>,
    pub theme: Option<String>,
    pub viewport: Option<Viewport>,
    pub image_uri: String,
    pub commit_id: Option<String>,
    pub captured_at: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewScreenshot {
    pub label: String,
    pub scene: Option<String>,
    pub state: Option<String>,
    pub theme: Option<String>,
    pub viewport: Option<Viewport>,
    pub image_uri: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gallery {
    pub project_id: String,
    pub branch: String,
    pub issue_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishMode {
    Replace,
    Append,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchSummary {
    pub branch: String,
    pub issue_id: Option<String>,
    pub count: usize,
    pub newest_at: u64,
    pub commits: Vec<Option<String>>,
}

const COLUMNS: &str = "id, label, scene, state, theme, viewport_width, viewport_height, \
                       image_uri, commit_id, captured_at";

fn read_row(row: &cairn_db::turso::Row) -> cairn_core_base::storage::DbResult<Screenshot> {
    let viewport = match (row.opt_i64(5)?, row.opt_i64(6)?) {
        (Some(width), Some(height)) => Some(Viewport {
            width: width.clamp(0, u32::MAX as i64) as u32,
            height: height.clamp(0, u32::MAX as i64) as u32,
        }),
        _ => None,
    };
    Ok(Screenshot {
        id: row.text(0)?,
        label: row.text(1)?,
        scene: row.opt_text(2)?,
        state: row.opt_text(3)?,
        theme: row.opt_text(4)?,
        viewport,
        image_uri: row.text(7)?,
        commit_id: row.opt_text(8)?,
        captured_at: row.i64(9)?.max(0) as u64,
    })
}

pub async fn list(db: &LocalDb, project_id: &str, branch: &str) -> Result<Vec<Screenshot>, String> {
    db.query_all(
        format!(
            "SELECT {COLUMNS} FROM preview_captures WHERE project_id = ?1 AND branch = ?2 \
             ORDER BY sort_order, rowid"
        ),
        (project_id.to_string(), branch.to_string()),
        read_row,
    )
    .await
    .map_err(|error| format!("read the preview screenshots of {branch}: {error}"))
}

pub async fn publish(
    db: &LocalDb,
    gallery: &Gallery,
    mode: PublishMode,
    items: Vec<NewScreenshot>,
    commit_id: Option<String>,
    captured_at: u64,
) -> Result<Vec<Screenshot>, String> {
    let rows: Vec<Screenshot> = items
        .into_iter()
        .map(|item| Screenshot {
            id: uuid::Uuid::now_v7().to_string(),
            label: item.label,
            scene: item.scene,
            state: item.state,
            theme: item.theme,
            viewport: item.viewport,
            image_uri: item.image_uri,
            commit_id: commit_id.clone(),
            captured_at,
        })
        .collect();
    let (gallery_owned, written) = (gallery.clone(), rows.clone());
    db.write(move |conn| {
        let (gallery, rows) = (gallery_owned.clone(), written.clone());
        Box::pin(async move {
            let start = match mode {
                PublishMode::Replace => {
                    conn.execute(
                        "DELETE FROM preview_captures WHERE project_id = ?1 AND branch = ?2",
                        params![gallery.project_id.as_str(), gallery.branch.as_str()],
                    )
                    .await?;
                    0
                }
                PublishMode::Append => {
                    let mut next = conn
                        .query(
                            "SELECT COALESCE(MAX(sort_order) + 1, 0) FROM preview_captures \
                             WHERE project_id = ?1 AND branch = ?2",
                            params![gallery.project_id.as_str(), gallery.branch.as_str()],
                        )
                        .await?;
                    match next.next().await? {
                        Some(row) => row.i64(0)?,
                        None => 0,
                    }
                }
            };
            for (offset, row) in rows.iter().enumerate() {
                conn.execute(
                    "INSERT INTO preview_captures (id, project_id, branch, issue_id, label, scene, \
                     state, theme, viewport_width, viewport_height, image_uri, commit_id, \
                     captured_at, sort_order) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                    params![
                        row.id.as_str(),
                        gallery.project_id.as_str(),
                        gallery.branch.as_str(),
                        gallery.issue_id.as_deref(),
                        row.label.as_str(),
                        row.scene.as_deref(),
                        row.state.as_deref(),
                        row.theme.as_deref(),
                        row.viewport.map(|viewport| viewport.width as i64),
                        row.viewport.map(|viewport| viewport.height as i64),
                        row.image_uri.as_str(),
                        row.commit_id.as_deref(),
                        row.captured_at as i64,
                        start + offset as i64
                    ],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| {
        format!(
            "record the preview screenshots of {}: {error}",
            gallery.branch
        )
    })?;
    Ok(rows)
}

pub async fn delete(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    ids: Option<Vec<String>>,
) -> Result<usize, String> {
    let (project, name) = (project_id.to_string(), branch.to_string());
    db.write(move |conn| {
        let (project, name, ids) = (project.clone(), name.clone(), ids.clone());
        Box::pin(async move {
            let Some(ids) = ids else {
                let removed = conn
                    .execute(
                        "DELETE FROM preview_captures WHERE project_id = ?1 AND branch = ?2",
                        params![project.as_str(), name.as_str()],
                    )
                    .await?;
                return Ok(removed as usize);
            };
            let mut missing = Vec::new();
            for id in &ids {
                let mut found = conn
                    .query(
                        "SELECT 1 FROM preview_captures WHERE id = ?1 AND project_id = ?2 AND branch = ?3",
                        params![id.as_str(), project.as_str(), name.as_str()],
                    )
                    .await?;
                if found.next().await?.is_none() {
                    missing.push(id.clone());
                }
            }
            if !missing.is_empty() {
                return Err(DbError::internal(format!(
                    "no preview screenshot on `{name}` has id {}; read cairn:~/preview for the ids it holds",
                    missing.join(", ")
                )));
            }
            let mut removed = 0;
            for id in &ids {
                removed += conn
                    .execute(
                        "DELETE FROM preview_captures WHERE id = ?1",
                        params![id.as_str()],
                    )
                    .await? as usize;
            }
            Ok(removed)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn branches(db: &LocalDb, project_id: &str) -> Result<Vec<BranchSummary>, String> {
    let rows = db
        .query_all(
            "SELECT branch, issue_id, commit_id, captured_at FROM preview_captures \
             WHERE project_id = ?1 ORDER BY branch, sort_order",
            (project_id.to_string(),),
            |row| {
                Ok((
                    row.text(0)?,
                    row.opt_text(1)?,
                    row.opt_text(2)?,
                    row.i64(3)?,
                ))
            },
        )
        .await
        .map_err(|error| format!("read the project's preview screenshots: {error}"))?;
    let mut summaries: Vec<BranchSummary> = Vec::new();
    for (branch, issue_id, commit_id, captured_at) in rows {
        let captured_at = captured_at.max(0) as u64;
        match summaries.last_mut() {
            Some(summary) if summary.branch == branch => {
                summary.count += 1;
                summary.issue_id = summary.issue_id.take().or(issue_id);
                summary.newest_at = summary.newest_at.max(captured_at);
                summary.commits.push(commit_id);
            }
            _ => summaries.push(BranchSummary {
                branch,
                issue_id,
                count: 1,
                newest_at: captured_at,
                commits: vec![commit_id],
            }),
        }
    }
    summaries.sort_by_key(|summary| std::cmp::Reverse(summary.newest_at));
    Ok(summaries)
}

pub fn is_stale(commit_id: Option<&str>, head: Option<&str>) -> bool {
    matches!((commit_id, head), (Some(commit), Some(head)) if commit != head)
}

pub async fn branch_head(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
) -> Result<String, String> {
    let (repository, _) =
        cairn_core_base::projects::crud::resolve_local_repo_path_and_key(&orch.db, project_id)
            .await
            .map_err(|error| format!("reading the project's repository: {error}"))?;
    let repository = repository
        .filter(|path| !path.trim().is_empty())
        .ok_or_else(|| "the project has no local repository".to_string())?;
    crate::fleet::residency::resolve_logical_commit(orch, Path::new(&repository), branch).await
}

pub async fn announce(orch: &Orchestrator, project_id: &str, branch: &str) {
    let action_run_id = orch
        .db
        .local
        .query_opt(
            "SELECT id FROM merge_requests WHERE project_id = ?1 AND source_branch = ?2 \
             ORDER BY rowid DESC LIMIT 1",
            (project_id.to_string(), branch.to_string()),
            |row| row.text(0),
        )
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(%error, branch, "could not find the merge request of a preview gallery");
            None
        });
    let _ = orch.services.emitter.emit(
        "preview-screenshots-changed",
        serde_json::json!({"projectId": project_id, "branch": branch, "actionRunId": action_run_id}),
    );
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "preview_captures", "projectId": project_id}),
    );
}

#[cfg(test)]
mod tests;
