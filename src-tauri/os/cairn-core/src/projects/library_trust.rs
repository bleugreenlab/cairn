//! The operator's trust in a project's library definitions.
//!
//! A project's `.cairn/` can define agents, recipes, skills, responses, routes
//! and workflows that shadow the workspace's and the packs'. Those files arrive
//! with a clone or a merge, so the resolver skips them until the operator trusts
//! the project (`cairn_config::library`). Trust is the only gate: once the
//! project is trusted, every definition in its `.cairn/` takes effect as it
//! stands, and later changes to them, tool grants, hooks, skill scripts and
//! model selection included, take effect without asking.
//!
//! Trust is recorded here, in the private database, for one checkout: the path
//! the project had when it was trusted. When the project's checkout moves, the
//! trust is cleared and the clear is journaled with both paths. Every act is
//! the operator's (the runner commands check the caller's credentials) and is
//! journaled in `authorization_events`.
//!
//! The resolver reads trust synchronously from the in-memory registry in
//! `cairn_config::library::trust`; [`refresh`] rebuilds that registry from the
//! database and runs after every change here and at startup.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use cairn_common::authorization::AuthorityMutation;
use cairn_common::identity::PrincipalRef;
use cairn_common::ids;
use serde::Serialize;

use crate::config::library::{self, LibraryRoots, ProjectLayer, ProjectTrust};
use crate::config::{project_definitions, ProjectDefinition};
use crate::db::DbState;
use crate::storage::{LocalDb, RowExt};

/// One trusted project as stored.
#[derive(Debug, Clone, PartialEq)]
pub struct TrustRecord {
    pub project_id: String,
    pub project_key: String,
    /// The checkout that was trusted.
    pub project_path: String,
    pub trusted_at_ms: i64,
}

/// What the trust panel shows for one project.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectLibraryStatus {
    pub project_id: String,
    pub project_key: String,
    /// The project's checkout on this machine, when it has one.
    pub path: Option<String>,
    pub trusted: bool,
    pub trusted_at_ms: Option<i64>,
    pub definitions: Vec<ProjectDefinition>,
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn principal_json(actor: &PrincipalRef) -> Result<String, String> {
    serde_json::to_string(actor)
        .map_err(|error| format!("the operator cannot be recorded: {error}"))
}

fn same_path(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    match (Path::new(a).canonicalize(), Path::new(b).canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

/// Every stored trust record.
pub async fn load_all(db: &LocalDb) -> Result<Vec<TrustRecord>, String> {
    db.query_all(
        "SELECT project_id, project_key, project_path, trusted_at_ms
           FROM project_library_trust",
        (),
        |row| {
            Ok(TrustRecord {
                project_id: row.text(0)?,
                project_key: row.text(1)?,
                project_path: row.text(2)?,
                trusted_at_ms: row.i64(3)?,
            })
        },
    )
    .await
    .map_err(|error| format!("load project library trust: {error}"))
}

async fn load(db: &LocalDb, project_id: &str) -> Result<Option<TrustRecord>, String> {
    Ok(load_all(db)
        .await?
        .into_iter()
        .find(|record| record.project_id == project_id))
}

async fn delete_rows(db: &LocalDb, project_id: &str) -> Result<(), String> {
    db.execute(
        "DELETE FROM project_library_trust WHERE project_id = ?1",
        (project_id,),
    )
    .await
    .map_err(|error| format!("clear project library trust: {error}"))?;
    Ok(())
}

/// Every project this install knows a checkout for, read from the private
/// database alone so startup needs no team replica: a local project's
/// `projects.repo_path`, and a team project's `project_routes.local_repo_path`.
/// Answers `(project id when local, key, path)`; a team project is known here
/// by its key.
async fn checkouts(
    db: &LocalDb,
) -> Result<(BTreeMap<String, (String, String)>, BTreeMap<String, String>), String> {
    let local = db
        .query_all("SELECT id, key, repo_path FROM projects", (), |row| {
            Ok((row.text(0)?, row.text(1)?, row.text(2)?))
        })
        .await
        .map_err(|error| format!("list projects: {error}"))?
        .into_iter()
        .filter(|(_, _, path)| !path.is_empty())
        .map(|(id, key, path)| (id, (key, path)))
        .collect();
    let team = db
        .query_all(
            "SELECT project_key, local_repo_path FROM project_routes
              WHERE team_id IS NOT NULL AND local_repo_path IS NOT NULL",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("list team project checkouts: {error}"))?
        .into_iter()
        .collect();
    Ok((local, team))
}

/// The checkout `project_id` has now, from the same private reads [`refresh`]
/// uses.
fn current_path(
    project_id: &str,
    project_key: &str,
    local: &BTreeMap<String, (String, String)>,
    team: &BTreeMap<String, String>,
) -> Option<String> {
    match ids::parse_route_scope(project_id) {
        Ok(ids::RouteScope::Local) => local.get(project_id).map(|(_, path)| path.clone()),
        Ok(ids::RouteScope::Team(_)) => team
            .get(&cairn_uri::canonical_project(project_key))
            .cloned(),
        Err(_) => None,
    }
}

/// Rebuild the resolver's trust registry from the database, first clearing the
/// trust of every project whose checkout moved or that no longer exists.
///
/// `cause` is the principal whose act this refresh follows (a clone that
/// repointed a team project, say), recorded on any clear it journals.
pub async fn refresh(dbs: &DbState, cause: Option<&PrincipalRef>) -> Result<(), String> {
    let db = &dbs.local;
    let (local, team) = checkouts(db).await?;
    let mut trusted = Vec::new();
    for record in load_all(db).await? {
        match current_path(&record.project_id, &record.project_key, &local, &team) {
            Some(path) if same_path(&path, &record.project_path) => trusted.push(record),
            moved => {
                delete_rows(db, &record.project_id).await?;
                let summary = match &moved {
                    Some(path) => format!(
                        "cleared the library trust of {}: its checkout moved from {} to {}",
                        record.project_key,
                        record.project_path,
                        path
                    ),
                    None => format!(
                        "cleared the library trust of {}: the project no longer has a checkout here (it was at {})",
                        record.project_key,
                        record.project_path
                    ),
                };
                log::info!("{summary}");
                crate::authorization::journal_project_library_act(
                    db,
                    &record.project_id,
                    AuthorityMutation::Delete,
                    summary,
                    cause.cloned(),
                )
                .await;
            }
        }
    }

    let mut entries: BTreeMap<PathBuf, (String, ProjectTrust)> = BTreeMap::new();
    for (key, path) in local.values() {
        entries.insert(PathBuf::from(path), (key.clone(), ProjectTrust::Untrusted));
    }
    for (key, path) in &team {
        entries
            .entry(PathBuf::from(path))
            .or_insert_with(|| (key.clone(), ProjectTrust::Untrusted));
    }
    for record in trusted {
        entries.insert(
            PathBuf::from(&record.project_path),
            (record.project_key, ProjectTrust::Trusted),
        );
    }
    let source = format!("{:p}", std::sync::Arc::as_ptr(&dbs.local));
    library::trust::replace_all(
        &source,
        entries
            .into_iter()
            .map(|(path, (key, trust))| (path, key, trust)),
    );
    Ok(())
}

/// The project's key and its checkout on this machine.
async fn project_checkout(
    dbs: &DbState,
    project_id: &str,
) -> Result<(String, Option<String>), String> {
    let (path, key) = crate::projects::crud::resolve_local_repo_path_and_key(dbs, project_id)
        .await
        .map_err(|error| error.to_string())?;
    Ok((key, path.filter(|path| !path.is_empty())))
}

fn roots_for(
    config_dir: &Path,
    key: &str,
    path: &str,
    record: Option<&TrustRecord>,
) -> LibraryRoots {
    let trust = match record {
        Some(record) if same_path(&record.project_path, path) => ProjectTrust::Trusted,
        _ => ProjectTrust::Untrusted,
    };
    LibraryRoots::workspace(config_dir).with_project(ProjectLayer {
        key: key.to_string(),
        path: PathBuf::from(path),
        trust,
    })
}

/// The project's trust and every definition it holds, for the operator to
/// review.
pub async fn status(
    dbs: &DbState,
    config_dir: &Path,
    project_id: &str,
) -> Result<ProjectLibraryStatus, String> {
    let (key, path) = project_checkout(dbs, project_id).await?;
    let record = load(&dbs.local, project_id).await?;
    let definitions = match &path {
        Some(path) => project_definitions(&roots_for(config_dir, &key, path, record.as_ref())),
        None => Vec::new(),
    };
    let trusted = match (&record, &path) {
        (Some(record), Some(path)) => same_path(&record.project_path, path),
        _ => false,
    };
    Ok(ProjectLibraryStatus {
        project_id: project_id.to_string(),
        project_key: key,
        path,
        trusted,
        trusted_at_ms: record
            .filter(|_| trusted)
            .map(|record| record.trusted_at_ms),
        definitions,
    })
}

/// The operator trusts the project's checkout. Every definition in it takes
/// effect at once, and so does every later change to them. Trusting an
/// already-trusted project changes nothing.
pub async fn trust(
    dbs: &DbState,
    config_dir: &Path,
    project_id: &str,
    operator: &PrincipalRef,
) -> Result<ProjectLibraryStatus, String> {
    let (key, path) = project_checkout(dbs, project_id).await?;
    let path = path.ok_or_else(|| {
        format!("{key} has no checkout on this machine, so there is nothing to trust")
    })?;
    let existing = load(&dbs.local, project_id).await?;
    if !existing
        .as_ref()
        .is_some_and(|record| same_path(&record.project_path, &path))
    {
        delete_rows(&dbs.local, project_id).await?;
        dbs.local
            .execute(
                "INSERT INTO project_library_trust
                      (project_id, project_key, project_path, trusted_by_json, trusted_at_ms)
                      VALUES (?1, ?2, ?3, ?4, ?5)",
                (
                    project_id,
                    key.as_str(),
                    path.as_str(),
                    principal_json(operator)?.as_str(),
                    now_ms(),
                ),
            )
            .await
            .map_err(|error| format!("record project library trust: {error}"))?;
        crate::authorization::journal_project_library_act(
            &dbs.local,
            project_id,
            AuthorityMutation::Create,
            format!("trusted the library definitions of {key} at {path}"),
            Some(operator.clone()),
        )
        .await;
    }
    refresh(dbs, Some(operator)).await?;
    status(dbs, config_dir, project_id).await
}

/// The operator withdraws trust from the project. Takes effect at the next
/// resolution.
pub async fn revoke(
    dbs: &DbState,
    config_dir: &Path,
    project_id: &str,
    operator: &PrincipalRef,
) -> Result<ProjectLibraryStatus, String> {
    if let Some(record) = load(&dbs.local, project_id).await? {
        delete_rows(&dbs.local, project_id).await?;
        crate::authorization::journal_project_library_act(
            &dbs.local,
            project_id,
            AuthorityMutation::Delete,
            format!(
                "revoked the library trust of {} at {}",
                record.project_key, record.project_path
            ),
            Some(operator.clone()),
        )
        .await;
    }
    refresh(dbs, Some(operator)).await?;
    status(dbs, config_dir, project_id).await
}

#[cfg(test)]
mod tests;
