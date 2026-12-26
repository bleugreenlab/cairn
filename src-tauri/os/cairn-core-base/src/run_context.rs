use std::sync::Arc;

use cairn_common::protocol::CallbackRequest;

use crate::storage::{DbError, DbResult, LocalDb, RowExt};

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct RunContext {
    pub run_id: String,
    pub job_id: String,
    pub exec_seq: Option<i32>,
    pub issue_id: Option<String>,
    pub issue_number: Option<i32>,
    pub thread_id: Option<String>,
    pub project_id: String,
    pub project_key: String,
    pub job_name: Option<String>,
    pub agent_config_id: Option<String>,
}

impl RunContext {
    #[allow(dead_code)]
    pub fn issue_key(&self) -> Option<String> {
        self.issue_number
            .map(|num| format!("{}/{}", self.project_key, num))
    }
}

pub fn required_run_id(request: &CallbackRequest) -> Result<&str, String> {
    request
        .run_id
        .as_deref()
        .filter(|run_id| !run_id.is_empty())
        .ok_or_else(|| "Authenticated agent request is missing its run ID".to_string())
}

pub const DEICTIC_OUTSIDE_RUN: &str = "Home paths (`cairn:~/...`) and project paths \
     (`cairn:@/...`) resolve only for an agent node inside a Cairn run, and this request comes \
     from outside one. Address the resource by its canonical URI instead: \
     `cairn://p/PROJECT/...` (projects are listed at `cairn://projects`; the URI grammar is at \
     `cairn://help`).";

pub async fn deictic_home_uri(
    dbs: &crate::db::DbState,
    request: &CallbackRequest,
) -> Result<String, String> {
    if required_run_id(request).is_err() {
        return Err(DEICTIC_OUTSIDE_RUN.to_string());
    }
    lookup_home_uri_routed(dbs, request).await
}

pub async fn lookup_run(db: &LocalDb, request: &CallbackRequest) -> Result<RunContext, String> {
    lookup_run_by_id(db, required_run_id(request)?).await
}

pub async fn lookup_home_uri(db: &LocalDb, request: &CallbackRequest) -> Result<String, String> {
    lookup_home_uri_by_run_id(db, required_run_id(request)?).await
}

// WHY: Probe the private database first, where most runs live; return the owner so downstream writes cannot misroute team runs.
pub async fn lookup_run_routed(
    dbs: &crate::db::DbState,
    request: &CallbackRequest,
) -> Result<(RunContext, Arc<LocalDb>), String> {
    let run_id = required_run_id(request)?;
    let db = crate::routing::routing_db_for_id(dbs, run_id)
        .await
        .map_err(|e| e.to_string())?;
    let ctx = lookup_run_by_id(&db, run_id).await?;
    Ok((ctx, db))
}

pub async fn lookup_home_uri_routed(
    dbs: &crate::db::DbState,
    request: &CallbackRequest,
) -> Result<String, String> {
    let run_id = required_run_id(request)?;
    let db = crate::routing::routing_db_for_id(dbs, run_id)
        .await
        .map_err(|e| e.to_string())?;
    lookup_home_uri_by_run_id(&db, run_id).await
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedAgent {
    pub home: String,
    pub run_id: String,
    pub job_id: String,
}

impl AuthenticatedAgent {
    pub fn appearance(
        &self,
        at: i64,
    ) -> Result<
        (
            cairn_common::identity::PrincipalRef,
            cairn_common::identity::AppearanceSnapshot,
        ),
        String,
    > {
        use cairn_common::identity::{
            Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, PrincipalRef,
            VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
        };
        let principal = PrincipalRef::Agent {
            node: self.home.clone(),
            run_id: Some(self.run_id.clone()),
        };
        let verification = VerificationRecord::new(
            VerificationMethod::NodeSession,
            VerificationStatus::Verified,
            None,
            None,
            Some(self.run_id.clone()),
            None,
            VerificationStrength::new("session-bound").map_err(|error| error.to_string())?,
            at,
            Vec::new(),
        )
        .map_err(|error| error.to_string())?;
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::ResourcePatch,
            Address::Resource {
                node: self.home.clone(),
            },
            verification,
            at,
            None,
        )
        .map_err(|error| error.to_string())?;
        let appearance = AppearanceSnapshot::new(principal.clone(), evidence, vec![], None)
            .map_err(|error| error.to_string())?;
        Ok((principal, appearance))
    }
}

pub async fn authenticated_agent(
    dbs: &crate::db::DbState,
    request: &CallbackRequest,
) -> Result<AuthenticatedAgent, String> {
    authenticated_agent_for_run(dbs, required_run_id(request)?).await
}

pub async fn authenticated_agent_for_run(
    dbs: &crate::db::DbState,
    live_run_id: &str,
) -> Result<AuthenticatedAgent, String> {
    if live_run_id.is_empty() {
        return Err("Authenticated agent request is missing its run ID".to_string());
    }
    let db = crate::routing::routing_db_for_id(dbs, live_run_id)
        .await
        .map_err(|e| e.to_string())?;
    let run = lookup_run_by_id(&db, live_run_id).await?;
    if run.run_id != live_run_id {
        return Err("Authenticated agent run does not match the resolved live run".to_string());
    }
    let home = lookup_home_uri_by_run_id(&db, live_run_id).await?;
    cairn_common::identity::PrincipalRef::Agent {
        node: home.clone(),
        run_id: Some(live_run_id.to_string()),
    }
    .validate_at(cairn_common::identity::PrincipalPosition::AppearancePrincipal)
    .map_err(|error| {
        format!("Authenticated run's home {home} is not a canonical agent home: {error}")
    })?;
    Ok(AuthenticatedAgent {
        home,
        run_id: live_run_id.to_string(),
        job_id: run.job_id,
    })
}

pub async fn acting_thread_id(
    dbs: &crate::db::DbState,
    agent: &AuthenticatedAgent,
) -> Option<String> {
    let db = crate::routing::routing_db_for_id(dbs, &agent.run_id)
        .await
        .ok()?;
    db.query_opt(
        "SELECT thread_id FROM jobs WHERE id = ?1 AND thread_id IS NOT NULL",
        (agent.job_id.clone(),),
        |row| row.text(0),
    )
    .await
    .ok()
    .flatten()
}

pub async fn lookup_home_uri_by_run_id(db: &LocalDb, run_id: &str) -> Result<String, String> {
    resolve_home_uri_by_run_id(db, run_id)
        .await
        .map_err(|e| e.to_string())?
}

pub async fn resolve_home_uri_by_run_id(
    db: &LocalDb,
    run_id: &str,
) -> DbResult<Result<String, String>> {
    let run_id = run_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT job_id FROM runs WHERE id = ?1 LIMIT 1",
                    (run_id.as_str(),),
                )
                .await?;

            let Some(row) = rows.next().await? else {
                return Ok(Err(DbError::Row(format!(
                    "No run found with id '{}'",
                    run_id
                ))
                .to_string()));
            };
            let job_id = row.text(0)?;
            Ok(cairn_db::lineage::home_uri_for_job_conn(conn, &job_id)
                .await?
                .ok_or_else(|| {
                    DbError::Row(format!("Cannot build home URI for run {run_id}")).to_string()
                }))
        })
    })
    .await
}

pub async fn lookup_run_by_id(db: &LocalDb, run_id: &str) -> Result<RunContext, String> {
    let run_id = run_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "
                    SELECT r.id, r.job_id, j.execution_id, j.recipe_node_id,
                           r.issue_id, i.number, j.project_id, p.key, j.node_name,
                           e.seq, j.agent_config_id, j.thread_id
                    FROM runs r
                    JOIN jobs j ON r.job_id = j.id
                    LEFT JOIN issues i ON r.issue_id = i.id
                    JOIN projects p ON j.project_id = p.id
                    LEFT JOIN executions e ON j.execution_id = e.id
                    WHERE r.id = ?1
                    LIMIT 1
                    ",
                    (run_id.as_str(),),
                )
                .await?;

            rows.next()
                .await?
                .map(|row| run_context_from_row(&row))
                .transpose()?
                .ok_or_else(|| DbError::Row(format!("No run found with id '{}'", run_id)))
        })
    })
    .await
    .map_err(|e| e.to_string())
}

fn run_context_from_row(row: &cairn_db::turso::Row) -> DbResult<RunContext> {
    let issue_number = row.opt_i64(5)?.map(|value| value as i32);
    let exec_seq = row.opt_i64(9)?.map(|value| value as i32);
    let job_name = row.opt_text(8)?;

    Ok(RunContext {
        run_id: row.text(0)?,
        job_id: row.opt_text(1)?.unwrap_or_default(),
        exec_seq,
        issue_id: row.opt_text(4)?,
        issue_number,
        thread_id: row.opt_text(11)?,
        project_id: row.text(6)?,
        project_key: row.text(7)?,
        job_name,
        agent_config_id: row.opt_text(10)?,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstallationReadAccess {
    DesktopOperator,
    BrowserOperator,
    PersonalWorkspace,
    Project { project_id: String },
    EnrolledRemoteClient,
}

pub async fn project_installation_read_access(
    dbs: &crate::db::DbState,
    project_id: &str,
) -> Result<InstallationReadAccess, String> {
    let db = crate::routing::owning_db_for_project(dbs, project_id)
        .await
        .map_err(|error| error.to_string())?;
    project_installation_read_access_in_db(&db, project_id).await
}

pub async fn project_installation_read_access_in_db(
    db: &LocalDb,
    project_id: &str,
) -> Result<InstallationReadAccess, String> {
    let workspace_id = db
        .query_text(
            "SELECT workspace_id FROM projects WHERE id = ?1",
            (project_id.to_string(),),
        )
        .await
        .map_err(|error| format!("Could not load the owning project: {error}"))?
        .ok_or("The owning project could not be found")?;
    if workspace_id == crate::labels::crud::DEFAULT_WORKSPACE_ID {
        Ok(InstallationReadAccess::PersonalWorkspace)
    } else {
        Ok(InstallationReadAccess::Project {
            project_id: project_id.to_string(),
        })
    }
}

pub async fn project_id_by_key(db: &LocalDb, key: &str) -> Result<String, String> {
    let key = cairn_uri::canonical_project(key);
    db.query_text(
        "SELECT id FROM projects WHERE key = ?1 LIMIT 1",
        (key.clone(),),
    )
    .await
    .map_err(|e| format!("Failed to load project: {e}"))?
    .ok_or_else(|| format!("No project found with key '{key}'"))
}

pub async fn project_path(db: &LocalDb, project_id: &str) -> Result<Option<String>, String> {
    let project_id = project_id.to_string();
    db.query_text(
        "SELECT repo_path FROM projects WHERE id = ?1",
        (project_id,),
    )
    .await
    .map_err(|e| format!("Failed to load project path: {}", e))
}
