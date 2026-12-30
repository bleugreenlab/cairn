pub mod agents;
pub mod build_services;
pub mod check_exemption;
pub mod contextual_packages;
pub mod dev_commands;
pub mod machine_services;
pub mod mcp_servers;
pub mod mcp_setup;
mod operator_save_host;
#[cfg(test)]
mod origin_policy_tests;
pub mod pack;
pub mod project_settings;
pub mod responses;
pub mod routes;
pub mod secrets;
pub mod settings;
pub mod snapshot_migrate;
pub use cairn_config::addons;
pub use cairn_config::files::*;
pub use cairn_config::library;
pub use cairn_config::project_source;
pub use cairn_config::served_api;
pub use cairn_config::storage;

use std::path::{Path, PathBuf};

use cairn_config::{skills, workflows};
use cairn_core_base::storage::{DbError, LocalDb, RowExt};

pub fn get_config_dir() -> Result<PathBuf, String> {
    Ok(cairn_common::paths::cairn_home())
}

pub async fn get_project_path(db: &LocalDb, project_id: &str) -> Result<PathBuf, String> {
    let project_id = project_id.to_string();
    let repo_path = db
        .read(|conn| {
            let project_id = project_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT repo_path FROM projects WHERE id = ?1",
                        (project_id.as_str(),),
                    )
                    .await?;
                let row = rows
                    .next()
                    .await?
                    .ok_or_else(|| DbError::Row("project not found".to_string()))?;
                row.text(0)
            })
        })
        .await
        .map_err(|e| format!("Project not found: {e}"))?;

    Ok(PathBuf::from(repo_path))
}

pub fn ensure_config_dirs(config_dir: &Path) -> Result<(), String> {
    for dir in ["agents", "addons", "responses", "routes", "skills"] {
        let path = config_dir.join(dir);
        std::fs::create_dir_all(&path)
            .map_err(|e| format!("Failed to create directory {:?}: {}", path, e))?;
    }

    Ok(())
}

pub fn library_index(
    roots: &library::LibraryRoots,
) -> std::collections::BTreeMap<
    (library::LibraryKind, String),
    (library::Origin, library::ListedStatus),
> {
    use library::{LibraryKind, ListedStatus};
    fn rows<T>(
        kind: LibraryKind,
        listed: Result<Vec<library::Listed<T>>, String>,
    ) -> Vec<((LibraryKind, String), (library::Origin, ListedStatus))> {
        listed
            .unwrap_or_default()
            .into_iter()
            .filter(|row| {
                matches!(
                    row.status,
                    ListedStatus::Active | ListedStatus::Collision { .. }
                )
            })
            .map(|row| ((kind, row.name), (row.origin, row.status)))
            .collect()
    }
    let mut index = std::collections::BTreeMap::new();
    index.extend(rows(LibraryKind::Agent, agents::list_agent_rows(roots)));
    index.extend(rows(LibraryKind::Addon, addons::list_addon_rows(roots)));
    index.extend(rows(LibraryKind::Skill, skills::list_skill_rows(roots)));
    index.extend(rows(
        LibraryKind::Response,
        responses::list_response_rows(roots),
    ));
    index.extend(rows(LibraryKind::Route, routes::list_route_rows(roots)));
    index.extend(rows(
        LibraryKind::Workflow,
        workflows::list_workflow_rows(roots),
    ));
    index
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectDefinition {
    pub kind: library::LibraryKind,
    pub name: String,
    pub authority: Option<serde_json::Map<String, serde_json::Value>>,
    pub error: Option<String>,
    pub status: &'static str,
}

pub fn project_definitions(roots: &library::LibraryRoots) -> Vec<ProjectDefinition> {
    use library::{LibraryItem, LibraryKind};
    fn rows<T: LibraryItem>(
        kind: LibraryKind,
        listed: Result<Vec<library::Listed<T>>, String>,
    ) -> Vec<ProjectDefinition> {
        listed
            .unwrap_or_default()
            .into_iter()
            .filter(|row| row.origin.is_project())
            .map(|row| {
                let (authority, error) = match &row.entry {
                    ConfigResult::Ok(item) => (Some(item.authority()), None),
                    ConfigResult::Err { error, .. } => (None, Some(error.clone())),
                };
                ProjectDefinition {
                    kind,
                    name: row.name,
                    authority,
                    error,
                    status: row.status.as_str(),
                }
            })
            .collect()
    }
    let mut all = Vec::new();
    all.extend(rows(LibraryKind::Agent, agents::list_agent_rows(roots)));
    all.extend(rows(LibraryKind::Addon, addons::list_addon_rows(roots)));
    all.extend(rows(LibraryKind::Skill, skills::list_skill_rows(roots)));
    all.extend(rows(
        LibraryKind::Response,
        responses::list_response_rows(roots),
    ));
    all.extend(rows(LibraryKind::Route, routes::list_route_rows(roots)));
    all.extend(rows(
        LibraryKind::Workflow,
        workflows::list_workflow_rows(roots),
    ));
    all
}

#[cfg(any(test, feature = "test-utils"))]
pub fn trust_for_test(project: &Path, key: &str) {
    library::trust::set(project, key, library::ProjectTrust::Trusted);
}
