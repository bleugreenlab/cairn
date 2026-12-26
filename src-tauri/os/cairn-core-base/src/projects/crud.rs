use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use cairn_common::ids;
use cairn_config::project_source::ConfigSourceKind;
use cairn_db::{db_records::DbProject, error::CairnError, models::CreateProject};

use crate::services::Clock;
use crate::storage::{DbError, LocalDb, RowExt};

pub struct ProjectRepository {
    pub db: Arc<LocalDb>,
    pub project_id: String,
    pub project_key: String,
    pub local_repo_path: PathBuf,
    pub remote_url: Option<String>,
    pub default_branch: String,
    pub is_workspace: bool,
}

pub async fn resolve_project_repository(
    dbs: &crate::db::DbState,
    project_id: &str,
    config_dir: &Path,
) -> Result<ProjectRepository, CairnError> {
    let db = owning_db(dbs, project_id).await?;
    let project = get_db(&db, project_id)
        .await?
        .ok_or_else(|| CairnError::NotFound {
            entity: "project",
            id: project_id.to_string(),
        })?;
    let local_path = (!project.repo_path.trim().is_empty())
        .then_some(project.repo_path)
        .ok_or_else(|| {
            CairnError::Internal(format!(
                "project {} has no checkout registered on this machine",
                project.key
            ))
        })?;
    let local_repo_path = PathBuf::from(local_path);
    validate_project_checkout(&local_repo_path, config_dir)?;
    let remote_url = remote_url(&db, project_id)
        .await?
        .map(|url| crate::projects::remote::normalize_remote_url(&url))
        .transpose()?;

    Ok(ProjectRepository {
        db,
        project_id: project.id,
        project_key: project.key,
        local_repo_path,
        remote_url,
        default_branch: project.default_branch.unwrap_or_else(|| "main".to_string()),
        is_workspace: project.is_workspace != 0,
    })
}

fn validate_project_checkout(path: &Path, config_dir: &Path) -> Result<(), CairnError> {
    if !path.is_absolute() || !path.is_dir() {
        return Err(CairnError::Internal(format!(
            "registered project checkout is unavailable: {}",
            path.display()
        )));
    }
    let canonical = path.canonicalize()?;
    let config = config_dir
        .canonicalize()
        .unwrap_or_else(|_| config_dir.to_path_buf());
    if is_disposable_execution_storage(&canonical, &config) {
        return Err(CairnError::Internal(format!(
            "registered project checkout points into disposable execution storage: {}",
            canonical.display()
        )));
    }
    Ok(())
}

// WHY: executor homes are configurable, so build-slots is matched at any depth, which includes a
// remote cell's scratch where a test run's writable paths live.
fn is_disposable_execution_storage(canonical: &Path, config: &Path) -> bool {
    canonical.starts_with(config.join("scratch"))
        || canonical.starts_with(config.join("build-slots"))
        || canonical.starts_with(config.join("executions"))
        || canonical
            .components()
            .any(|component| matches!(component, Component::Normal(name) if name == "build-slots"))
}

pub async fn create_db(
    db: &LocalDb,
    clock: &dyn Clock,
    input: &CreateProject,
) -> Result<DbProject, CairnError> {
    if input.config_source != cairn_db::models::CreateProjectConfigSource::InTree {
        return Err(CairnError::Internal("Database-only project creation requires explicit configSource: in_tree; Workspace creation requires an authenticated principal and the workspace creation API".into()));
    }
    create_db_with_default_branch(db, clock, input, "main", ConfigSourceKind::InTree).await
}

pub async fn create_db_with_default_branch(
    db: &LocalDb,
    clock: &dyn Clock,
    input: &CreateProject,
    default_branch: &str,
    config_source: ConfigSourceKind,
) -> Result<DbProject, CairnError> {
    let now = clock.now() as i32;
    let id = input.id.clone().unwrap_or_else(ids::mint_local);
    let name = input.name.clone();
    let key = input.key.clone();
    let repo_path = input.repo_path.clone();
    let repository_id = id.clone();
    let default_branch = default_branch.to_string();
    let (upstream_full_name, upstream_default_branch) = match &input.upstream {
        Some(upstream) => (
            Some(upstream.full_name.clone()),
            Some(upstream.default_branch.clone()),
        ),
        None => (None, None),
    };

    db.write(|conn| {
        let id = id.clone();
        let name = name.clone();
        let key = key.clone();
        let repo_path = repo_path.clone();
        let repository_id = repository_id.clone();
        let default_branch = default_branch.clone();
        let upstream_full_name = upstream_full_name.clone();
        let upstream_default_branch = upstream_default_branch.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO projects(
                    id, workspace_id, name, key, repo_path, repository_id, context, docs_enabled,
                    default_branch, next_issue_number, created_at, updated_at,
                    is_workspace, config_source, upstream_full_name, upstream_default_branch
                 )
                 VALUES (?1, 'default', ?2, ?3, ?4, ?5, '', 1, ?6, 1, ?7, ?8, 0, ?9, ?10, ?11)",
                cairn_db::turso::params![
                    id.as_str(),
                    name.as_str(),
                    key.as_str(),
                    repo_path.as_str(),
                    repository_id.as_str(),
                    default_branch.as_str(),
                    now,
                    now,
                    config_source.as_str(),
                    upstream_full_name,
                    upstream_default_branch,
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await?;

    get_db(db, &id).await?.ok_or_else(|| CairnError::NotFound {
        entity: "project",
        id,
    })
}

pub async fn owning_db(dbs: &crate::db::DbState, _id: &str) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

pub async fn resolve_local_repo_path_and_key(
    dbs: &crate::db::DbState,
    project_id: &str,
) -> Result<(Option<String>, String), CairnError> {
    let (key, repo_path) = dbs
        .local
        .query_opt(
            "SELECT key, repo_path FROM projects WHERE id = ?1",
            (project_id.to_string(),),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await?
        .ok_or_else(|| CairnError::NotFound {
            entity: "project",
            id: project_id.to_string(),
        })?;
    Ok((Some(repo_path), key))
}

pub async fn remote_url(db: &LocalDb, id: &str) -> Result<Option<String>, CairnError> {
    let id = id.to_string();
    db.query_opt_text("SELECT remote_url FROM projects WHERE id = ?1", (id,))
        .await
        .map_err(CairnError::from)
}

pub async fn set_remote_url_db(db: &LocalDb, id: &str, remote_url: &str) -> Result<(), CairnError> {
    let id = id.to_string();
    let remote_url = remote_url.to_string();
    db.execute(
        "UPDATE projects SET remote_url = ?1, updated_at = strftime('%s','now') WHERE id = ?2",
        (remote_url, id),
    )
    .await?;
    Ok(())
}

fn projects_select(_db: &LocalDb, tail: &str) -> String {
    format!(
        "SELECT id, workspace_id, name, key, repo_path, context, docs_enabled,
                default_branch, next_issue_number, created_at, updated_at,
                ci_commands, setup_commands, terminal_commands, config,
                hidden, is_workspace, human_base_merge_policy, config_source,
                upstream_full_name, upstream_default_branch, upstream_tracking,
                upstream_auto_sync
         FROM projects {tail}"
    )
}

pub async fn get_db(db: &LocalDb, id: &str) -> Result<Option<DbProject>, CairnError> {
    let id = id.to_string();
    let sql = projects_select(db, "WHERE id = ?1");
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query(&sql, (id,)).await?;
            rows.next()
                .await?
                .map(|row| db_project_from_row(&row))
                .transpose()
        })
    })
    .await
    .map_err(CairnError::from)
}

pub async fn list_db(db: &LocalDb) -> Result<Vec<DbProject>, CairnError> {
    let sql = projects_select(db, "ORDER BY name ASC");
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query(&sql, ()).await?;
            let mut projects = Vec::new();
            while let Some(row) = rows.next().await? {
                projects.push(db_project_from_row(&row)?);
            }
            Ok(projects)
        })
    })
    .await
    .map_err(CairnError::from)
}

pub async fn seed_workspace_project_db(
    db: &LocalDb,
    clock: &dyn Clock,
    repo_path: &Path,
) -> Result<(), CairnError> {
    let now = clock.now() as i32;
    let repo_path = repo_path.to_string_lossy().to_string();
    // WHY: boot has no authenticated principal to author a project configuration store, so this
    // workspace-library row keeps its home-backed InTree semantics.
    db.write(|conn| {
        let repo_path = repo_path.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE projects SET key = 'ws'
                 WHERE id = 'workspace' AND is_workspace = 1 AND key = 'WS'",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO projects(
                    id, workspace_id, name, key, repo_path, repository_id, context, docs_enabled,
                    default_branch, next_issue_number, created_at, updated_at,
                    hidden, is_workspace, config_source
                 )
                 SELECT 'workspace', 'default', 'Workspace', 'ws', ?1, 'workspace', '', 1,
                        'main', 1, ?2, ?3, 0, 1, 'in_tree'
                 WHERE NOT EXISTS (
                     SELECT 1 FROM projects WHERE id = 'workspace' AND is_workspace = 1 AND key = 'ws'
                 )",
                (repo_path.as_str(), now, now),
            )
            .await?;
            Ok(())
        })
    })
    .await?;
    Ok(())
}

pub async fn team_workspace_project(team_db: &LocalDb) -> Result<Option<DbProject>, CairnError> {
    let sql = projects_select(team_db, "WHERE is_workspace = 1 LIMIT 1");
    team_db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn.query(&sql, ()).await?;
                rows.next()
                    .await?
                    .map(|row| db_project_from_row(&row))
                    .transpose()
            })
        })
        .await
        .map_err(CairnError::from)
}

pub async fn unhide_workspace_project_db(db: &LocalDb) -> Result<(), CairnError> {
    db.write(|conn| {
        Box::pin(async move {
            conn.execute("UPDATE projects SET hidden = 0 WHERE is_workspace = 1", ())
                .await?;
            Ok(())
        })
    })
    .await?;
    Ok(())
}

pub async fn update_timestamp_db(
    db: &LocalDb,
    clock: &dyn Clock,
    id: &str,
) -> Result<(), CairnError> {
    let now = clock.now() as i32;
    let id = id.to_string();
    db.write(|conn| {
        let id = id.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE projects SET updated_at = ?1 WHERE id = ?2",
                (now, id.as_str()),
            )
            .await?;
            Ok(())
        })
    })
    .await?;
    Ok(())
}

// WHY: no store guard; valid only before any job can reference the project. Every other writer
// goes through the engine's store-guarded write.
pub async fn seed_default_branch_db(
    db: &LocalDb,
    id: &str,
    branch: &str,
) -> Result<(), CairnError> {
    let id = id.to_string();
    let branch = branch.to_string();
    db.write(|conn| {
        let id = id.clone();
        let branch = branch.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE projects SET default_branch = ?1 WHERE id = ?2",
                (branch.as_str(), id.as_str()),
            )
            .await?;
            Ok(())
        })
    })
    .await?;
    Ok(())
}

pub async fn set_name_db(db: &LocalDb, id: &str, name: &str) -> Result<(), CairnError> {
    let id = id.to_string();
    let name = name.to_string();
    db.write(|conn| {
        let id = id.clone();
        let name = name.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE projects SET name = ?1 WHERE id = ?2",
                (name.as_str(), id.as_str()),
            )
            .await?;
            Ok(())
        })
    })
    .await?;
    Ok(())
}

pub async fn set_hidden_db(db: &LocalDb, id: &str, hidden: bool) -> Result<(), CairnError> {
    let id = id.to_string();
    let hidden = if hidden { 1 } else { 0 };
    db.write(|conn| {
        let id = id.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE projects SET hidden = ?1 WHERE id = ?2",
                (hidden, id.as_str()),
            )
            .await?;
            Ok(())
        })
    })
    .await?;
    Ok(())
}

pub async fn set_upstream_tracking_db(
    db: &LocalDb,
    id: &str,
    tracking: bool,
) -> Result<(), CairnError> {
    db.execute(
        "UPDATE projects SET upstream_tracking = ?1,
                upstream_auto_sync = CASE WHEN ?1 = 0 THEN 0 ELSE upstream_auto_sync END
          WHERE id = ?2",
        (i64::from(tracking), id.to_string()),
    )
    .await?;
    Ok(())
}

pub async fn set_upstream_auto_sync_db(
    db: &LocalDb,
    id: &str,
    auto_sync: bool,
) -> Result<(), CairnError> {
    db.execute(
        "UPDATE projects SET upstream_auto_sync = ?1 WHERE id = ?2 AND upstream_tracking = 1",
        (i64::from(auto_sync), id.to_string()),
    )
    .await?;
    Ok(())
}

pub async fn set_upstream_default_branch_db(
    db: &LocalDb,
    id: &str,
    previous: &str,
    branch: &str,
) -> Result<(), CairnError> {
    db.execute(
        "UPDATE projects SET upstream_default_branch = ?1
         WHERE id = ?2 AND upstream_default_branch = ?3",
        (branch.to_string(), id.to_string(), previous.to_string()),
    )
    .await?;
    Ok(())
}

pub async fn repo_path(db: &LocalDb, id: &str) -> Result<Option<String>, CairnError> {
    let id = id.to_string();
    db.query_text("SELECT repo_path FROM projects WHERE id = ?1", (id,))
        .await
        .map_err(CairnError::from)
}

fn db_project_from_row(row: &cairn_db::turso::Row) -> Result<DbProject, DbError> {
    Ok(DbProject {
        id: row.text(0)?,
        workspace_id: row.text(1)?,
        name: row.text(2)?,
        key: row.text(3)?,
        repo_path: row.text(4)?,
        context: row.opt_text(5)?,
        docs_enabled: row.opt_i64(6)?.map(|value| value as i32),
        default_branch: row.opt_text(7)?,
        next_issue_number: row.opt_i64(8)?.map(|value| value as i32),
        created_at: row.i64(9)? as i32,
        updated_at: row.i64(10)? as i32,
        ci_commands: row.opt_text(11)?,
        setup_commands: row.opt_text(12)?,
        terminal_commands: row.opt_text(13)?,
        config: row.opt_text(14)?,
        hidden: row.i64(15)? as i32,
        is_workspace: row.i64(16)? as i32,
        human_base_merge_policy: row.text(17)?,
        config_source: row.text(18)?,
        upstream_full_name: row.opt_text(19)?,
        upstream_default_branch: row.opt_text(20)?,
        upstream_tracking: row.i64(21)? != 0,
        upstream_auto_sync: row.i64(22)? != 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::labels::crud::DEFAULT_WORKSPACE_ID;
    use crate::services::RealClock;

    #[tokio::test]
    async fn local_project_creation_does_not_take_workspace_from_the_input() {
        let db = crate::storage::migrated_test_db("project-workspace-admission.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at)
             VALUES ('team', 'Team', 1, 1);",
        )
        .await
        .unwrap();
        let input: CreateProject = serde_json::from_value(serde_json::json!({
            "key": "local",
            "name": "Local",
            "repoPath": "/tmp/local",
            "configSource": "in_tree",
            "workspaceId": "team",
        }))
        .unwrap();

        let project = create_db(&db, &RealClock, &input).await.unwrap();
        assert_eq!(project.workspace_id, DEFAULT_WORKSPACE_ID);
    }
}
