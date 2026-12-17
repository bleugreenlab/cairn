use std::sync::Arc;

use cairn_common::protocol::CallbackRequest;

use crate::storage::{DbError, DbResult, LocalDb, RowExt};

/// Authenticated identity and project coordinate for one agent run.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct RunContext {
    pub run_id: String,
    pub job_id: String,
    pub exec_seq: Option<i32>, // Monotonic execution sequence number (for URIs)
    pub issue_id: Option<String>, // Null for project-level runs
    pub issue_number: Option<i32>, // Issue number for building issue keys (e.g., 123 for CAIRN-123)
    pub thread_id: Option<String>, // Authoritative owner for thread-session runs
    pub project_id: String,
    pub project_key: String,
    pub job_name: Option<String>, // Human-readable job name from execution snapshot (e.g., "builder-1")
    pub agent_config_id: Option<String>, // "workflow" identifies harness-backed workflow runs
}

impl RunContext {
    /// Get the issue key (e.g., "CAIRN-123") or None for project-level runs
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

/// Why a deictic target cannot resolve for a request that carries no run.
/// `cairn:~/` names the caller's own node and `cairn:@/` its project; a caller
/// outside a run (the CLI in an ordinary shell, an external MCP client) has
/// neither, and "missing its run ID" told it nothing about what to write instead.
pub const DEICTIC_OUTSIDE_RUN: &str = "Home paths (`cairn:~/...`) and project paths \
     (`cairn:@/...`) resolve only for an agent node inside a Cairn run, and this request comes \
     from outside one. Address the resource by its canonical URI instead: \
     `cairn://p/PROJECT/...` (projects are listed at `cairn://projects`; the URI grammar is at \
     `cairn://help`).";

/// The home a `cairn:~/` or `cairn:@/` target resolves against, refusing a
/// request with no run as [`DEICTIC_OUTSIDE_RUN`] before any lookup.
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

/// Resolve a run's context and the database that owns it (CAIRN-2132).
///
/// A run id is a globally-unique UUID and a project lives wholly in one
/// database, so a run appears in at most one open database. This probes the
/// private database first and short-circuits on a hit — the overwhelming
/// majority of installs have no team databases and most runs are local — and
/// only fans out across open team replicas on a private-DB miss. With no team
/// DBs open it degenerates to a single private-DB lookup: a strict no-op for
/// local-only installs. Returns the owning `Arc<LocalDb>` so every downstream
/// write for the request targets the right replica instead of defaulting to the
/// private database (which would silently misroute a shared-project run).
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

/// The home base URI for the request's run, searching every open database the
/// same way [`lookup_run_routed`] does (CAIRN-2132). Resolves `cairn:~/...`
/// targets for a run whose rows live in a team replica.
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

/// The live agent run behind an authenticated request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedAgent {
    /// The run's canonical agent home: a node, task, thread, or thread task URI.
    pub home: String,
    pub run_id: String,
    pub job_id: String,
}

impl AuthenticatedAgent {
    /// This run as a decision actor, and how it appeared: a resource write over
    /// its own verified node session. The one constructor for an agent's
    /// appearance, so every record an agent's write leaves names it the same
    /// way.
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

/// Resolve the request to its live run and that run's home, and require the
/// home to be a canonical agent home. This is what makes a write attributable to
/// an agent node from the authenticated session alone, never from the payload.
pub async fn authenticated_agent(
    dbs: &crate::db::DbState,
    request: &CallbackRequest,
) -> Result<AuthenticatedAgent, String> {
    authenticated_agent_for_run(dbs, required_run_id(request)?).await
}

/// [`authenticated_agent`] for a run id a caller already took from its
/// authenticated request, for a door that carries only the id onward.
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

/// The thread id an authenticated agent's job acts for, when it acts for
/// one; the same lineage a tenet proposer resolves.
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

/// [`lookup_home_uri_by_run_id`] with its two failures kept apart: the outer
/// `Err` is a database that could not be read, which may pass; the inner
/// `Err` is a run that was read and provably has no home (no such run, or a
/// job no home URI can be built for), which retrying does not change.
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

/// Why an authenticated batch whose run cannot be resolved may not commit.
///
/// Phrased once, beside the gate that returns it, so both commit verbs answer a
/// caller in the same words.
/// Resolve a project's database ID by canonical lowercase key.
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
