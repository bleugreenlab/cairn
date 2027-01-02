use crate::models::{ExecutionSnapshot, RecipeNodeType};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::params;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DoneVia {
    Handoff,
    Confirmation,
    Manual,
}

impl DoneVia {
    pub fn as_str(self) -> &'static str {
        match self {
            DoneVia::Handoff => "handoff",
            DoneVia::Confirmation => "confirmation",
            DoneVia::Manual => "manual",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "handoff" => Some(DoneVia::Handoff),
            "confirmation" => Some(DoneVia::Confirmation),
            "manual" => Some(DoneVia::Manual),
            _ => None,
        }
    }
}

fn is_downstream_work(node_type: &RecipeNodeType) -> bool {
    matches!(
        node_type,
        RecipeNodeType::Agent
            | RecipeNodeType::Action
            | RecipeNodeType::Pr
            | RecipeNodeType::Checkpoint
            | RecipeNodeType::Condition
            | RecipeNodeType::Decision
    )
}

pub fn is_report_terminal(snapshot: &ExecutionSnapshot, producer_node_id: &str) -> Option<String> {
    let nodes = &snapshot.recipe.nodes;
    let edges = &snapshot.recipe.edges;
    if nodes
        .iter()
        .any(|node| node.node_type == RecipeNodeType::Pr)
    {
        return None;
    }
    let node = |id: &str| nodes.iter().find(|node| node.id == id);
    let producer = node(producer_node_id)?;
    if producer.node_type != RecipeNodeType::Agent {
        return None;
    }
    if let Some(cairn_domain::ResolvedExecution::Declarative { settings, .. }) =
        snapshot.provenance.as_ref().map(|record| &record.resolved)
    {
        return match &settings.deliver {
            cairn_domain::ExecutionDelivery::Standard(cairn_domain::StandardDelivery::Report)
                if snapshot.declarative_owner() == Some(producer_node_id) =>
            {
                Some("report".into())
            }
            _ => None,
        };
    }
    let outgoing: Vec<_> = edges
        .iter()
        .filter(|edge| {
            edge.source_node_id == producer_node_id
                && edge.source_handle != crate::models::CONTEXT_SELF_HANDLE
        })
        .collect();
    if outgoing.iter().any(|edge| {
        node(&edge.target_node_id).is_some_and(|target| is_downstream_work(&target.node_type))
    }) {
        return None;
    }
    let artifact = outgoing
        .iter()
        .filter(|edge| edge.source_handle == crate::models::CONTEXT_OUT_HANDLE)
        .filter_map(|edge| node(&edge.target_node_id))
        .find(|target| {
            target.node_type == RecipeNodeType::Artifact
                && target
                    .artifact_config
                    .as_ref()
                    .is_some_and(|config| config.schema.is_some() && !config.name.is_empty())
        })?;
    let depended_on = edges.iter().any(|edge| {
        edge.source_node_id == artifact.id
            && node(&edge.target_node_id)
                .is_some_and(|target| is_downstream_work(&target.node_type))
    });
    if depended_on {
        return None;
    }
    artifact
        .artifact_config
        .as_ref()
        .map(|config| config.name.clone())
}

pub fn report_terminals(snapshot: &ExecutionSnapshot) -> Vec<(String, String)> {
    snapshot
        .recipe
        .nodes
        .iter()
        .filter_map(|node| {
            is_report_terminal(snapshot, &node.id).map(|name| (node.id.clone(), name))
        })
        .collect()
}

pub fn is_report_recipe(snapshot: &ExecutionSnapshot) -> bool {
    !report_terminals(snapshot).is_empty()
}

pub async fn issue_runs_report_recipe_conn(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<bool> {
    let Some(execution_id) = canonical_execution_conn(conn, issue_id).await? else {
        return Ok(false);
    };
    Ok(
        cairn_workflow::inputs::load_execution_snapshot_conn(conn, &execution_id)
            .await?
            .is_some_and(|snapshot| is_report_recipe(&snapshot)),
    )
}

async fn canonical_execution_conn(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<Option<String>> {
    cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT id FROM executions WHERE issue_id = ?1 AND lifecycle = 'canonical'
          ORDER BY seq DESC LIMIT 1",
        params![issue_id],
    )
    .await
}

pub(crate) async fn note_confirmed_conn(
    conn: &TrackedConnection,
    artifact_id: &str,
    via: DoneVia,
    appearance: Option<&cairn_common::identity::AppearanceSnapshot>,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT a.output_name, j.execution_id, j.recipe_node_id, e.lifecycle, e.issue_id
               FROM artifacts a
               JOIN jobs j ON j.id = a.job_id
               JOIN executions e ON e.id = j.execution_id
              WHERE a.id = ?1 AND a.confirmed = 1
                AND j.thread_id IS NULL AND j.parent_job_id IS NULL",
            params![artifact_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(false);
    };
    let (output_name, execution_id, node_id, lifecycle, issue_id) = (
        row.opt_text(0)?,
        row.text(1)?,
        row.opt_text(2)?,
        row.text(3)?,
        row.opt_text(4)?,
    );
    drop(rows);
    let (Some(output_name), Some(node_id), Some(_)) = (output_name, node_id, issue_id) else {
        return Ok(false);
    };
    if lifecycle != "canonical" {
        return Ok(false);
    }
    let Some(snapshot) =
        cairn_workflow::inputs::load_execution_snapshot_conn(conn, &execution_id).await?
    else {
        return Ok(false);
    };
    if is_report_terminal(&snapshot, &node_id).as_deref() != Some(output_name.as_str()) {
        return Ok(false);
    }
    let appearance = appearance
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| cairn_core_base::storage::DbError::internal(error.to_string()))?;
    conn.execute(
        "UPDATE executions
            SET report_resolution_artifact_id = ?2, report_resolution_via = ?3,
                report_resolution_at = ?4, report_resolution_appearance_json = ?5
          WHERE id = ?1",
        params![
            execution_id.as_str(),
            artifact_id,
            via.as_str(),
            chrono::Utc::now().timestamp(),
            appearance
        ],
    )
    .await?;
    Ok(true)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DoneRecord {
    pub artifact_uri: Option<String>,
    pub title: Option<String>,
    pub via: DoneVia,
    pub appearance_json: Option<String>,
}

pub(crate) async fn done_record_conn(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<DoneRecord> {
    let mut rows = conn
        .query(
            "SELECT id, report_resolution_artifact_id, report_resolution_via, report_resolution_appearance_json
               FROM executions WHERE issue_id = ?1 AND lifecycle = 'canonical'
              ORDER BY seq DESC LIMIT 1",
            params![issue_id],
        )
        .await?;
    let canonical = match rows.next().await? {
        Some(row) => Some((
            row.text(0)?,
            row.opt_text(1)?,
            row.opt_text(2)?,
            row.opt_text(3)?,
        )),
        None => None,
    };
    drop(rows);
    let Some((execution_id, intent_artifact, intent_via, intent_appearance)) = canonical else {
        return Ok(DoneRecord {
            artifact_uri: None,
            title: None,
            via: DoneVia::Manual,
            appearance_json: None,
        });
    };
    if let Some(artifact_id) = intent_artifact {
        conn.execute(
            "UPDATE executions
                SET report_resolution_artifact_id = NULL, report_resolution_via = NULL,
                    report_resolution_at = NULL, report_resolution_appearance_json = NULL
              WHERE id = ?1",
            params![execution_id.as_str()],
        )
        .await?;
        let (artifact_uri, title) = artifact_reference_conn(conn, &artifact_id).await?;
        return Ok(DoneRecord {
            artifact_uri,
            title,
            via: intent_via
                .as_deref()
                .and_then(DoneVia::parse)
                .unwrap_or(DoneVia::Confirmation),
            appearance_json: intent_appearance,
        });
    }
    let artifact_id = latest_confirmed_report_conn(conn, &execution_id).await?;
    let (artifact_uri, title) = match artifact_id {
        Some(artifact_id) => artifact_reference_conn(conn, &artifact_id).await?,
        None => (None, None),
    };
    Ok(DoneRecord {
        artifact_uri,
        title,
        via: DoneVia::Manual,
        appearance_json: None,
    })
}

async fn latest_confirmed_report_conn(
    conn: &TrackedConnection,
    execution_id: &str,
) -> DbResult<Option<String>> {
    let mut newest: Option<(i64, String)> = None;
    for (at, id) in confirmed_reports_conn(conn, execution_id).await? {
        if newest.as_ref().is_none_or(|(best, _)| at > *best) {
            newest = Some((at, id));
        }
    }
    Ok(newest.map(|(_, id)| id))
}

pub async fn confirmed_report(db: &LocalDb, issue_id: &str) -> Result<Option<String>, String> {
    let issue_id = issue_id.to_string();
    let data = db
        .read(move |conn| {
            let issue_id = issue_id.clone();
            Box::pin(async move { done_report_data_conn(conn, &issue_id).await })
        })
        .await
        .map_err(|error| error.to_string())?;
    Ok(data.and_then(|data| {
        crate::execution::delegation::runtime::results::parse_nonempty_artifact_content(&data)
    }))
}

async fn done_report_data_conn(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<Option<String>> {
    let named = cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT done_artifact_uri FROM issues WHERE id = ?1 AND done_artifact_uri IS NOT NULL",
        params![issue_id],
    )
    .await?;
    let (Some(named), Some(execution_id)) =
        (named, canonical_execution_conn(conn, issue_id).await?)
    else {
        return Ok(None);
    };
    for (_, id) in confirmed_reports_conn(conn, &execution_id).await? {
        if artifact_reference_conn(conn, &id).await?.0.as_deref() == Some(named.as_str()) {
            return cairn_core_base::storage::query_opt_text_conn(
                conn,
                "SELECT data FROM artifacts WHERE id = ?1 AND data IS NOT NULL",
                params![id.as_str()],
            )
            .await;
        }
    }
    Ok(None)
}

async fn confirmed_reports_conn(
    conn: &TrackedConnection,
    execution_id: &str,
) -> DbResult<Vec<(i64, String)>> {
    let Some(snapshot) =
        cairn_workflow::inputs::load_execution_snapshot_conn(conn, execution_id).await?
    else {
        return Ok(Vec::new());
    };
    let mut confirmed = Vec::new();
    for (node_id, name) in report_terminals(&snapshot) {
        let mut rows = conn
            .query(
                "SELECT a.id, a.updated_at FROM artifacts a JOIN jobs j ON j.id = a.job_id
                  WHERE j.execution_id = ?1 AND j.recipe_node_id = ?2 AND j.parent_job_id IS NULL
                    AND a.output_name = ?3 AND a.confirmed = 1
                  ORDER BY a.version DESC LIMIT 1",
                params![execution_id, node_id.as_str(), name.as_str()],
            )
            .await?;
        if let Some(row) = rows.next().await? {
            confirmed.push((row.i64(1)?, row.text(0)?));
        }
    }
    Ok(confirmed)
}

async fn artifact_reference_conn(
    conn: &TrackedConnection,
    artifact_id: &str,
) -> DbResult<(Option<String>, Option<String>)> {
    let mut rows = conn
        .query(
            "SELECT job_id, COALESCE(output_name, artifact_type), data FROM artifacts WHERE id = ?1",
            params![artifact_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok((None, None));
    };
    let (job_id, name, data) = (row.opt_text(0)?, row.text(1)?, row.opt_text(2)?);
    drop(rows);
    let title = data
        .and_then(|data| serde_json::from_str::<serde_json::Value>(&data).ok())
        .and_then(|data| {
            data.get("title")
                .and_then(|title| title.as_str())
                .map(str::trim)
                .filter(|title| !title.is_empty())
                .map(str::to_string)
        })
        .unwrap_or_else(|| name.clone());
    let home = match job_id {
        Some(job_id) => cairn_db::lineage::home_uri_for_job_conn(conn, &job_id).await?,
        None => None,
    };
    Ok((home.map(|home| format!("{home}/{name}")), Some(title)))
}

pub(crate) async fn pending_report_conn(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<Option<PendingReport>> {
    let Some(execution_id) = canonical_execution_conn(conn, issue_id).await? else {
        return Ok(None);
    };
    let Some(snapshot) =
        cairn_workflow::inputs::load_execution_snapshot_conn(conn, &execution_id).await?
    else {
        return Ok(None);
    };
    for (node_id, name) in report_terminals(&snapshot) {
        let mut rows = conn
            .query(
                "SELECT a.id, a.job_id, a.confirmed FROM artifacts a JOIN jobs j ON j.id = a.job_id
                  WHERE j.execution_id = ?1 AND j.recipe_node_id = ?2 AND j.parent_job_id IS NULL
                    AND j.status <> 'cancelled' AND a.output_name = ?3
                  ORDER BY a.version DESC LIMIT 1",
                params![execution_id.as_str(), node_id.as_str(), name.as_str()],
            )
            .await?;
        let Some(row) = rows.next().await? else {
            continue;
        };
        let (artifact_id, job_id, confirmed) = (row.text(0)?, row.text(1)?, row.i64(2)? != 0);
        drop(rows);
        if confirmed {
            continue;
        }
        let (artifact_uri, title) = artifact_reference_conn(conn, &artifact_id).await?;
        return Ok(Some(PendingReport {
            job_id,
            artifact_uri: artifact_uri.unwrap_or_else(|| artifact_id.clone()),
            artifact_id,
            title: title.unwrap_or(name),
        }));
    }
    Ok(None)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingReport {
    pub job_id: String,
    artifact_id: String,
    pub artifact_uri: String,
    pub title: String,
}

pub async fn pending_report(db: &LocalDb, issue_id: &str) -> Result<Option<PendingReport>, String> {
    let issue_id = issue_id.to_string();
    db.read(|conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move { pending_report_conn(conn, &issue_id).await })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn confirm_pending_report(
    orch: &crate::orchestrator::Orchestrator,
    issue_id: &str,
    confirmer: &crate::execution::checkpoints::Confirmer,
    dry_run: bool,
) -> Result<Option<PendingReport>, ReportConfirmError> {
    use crate::execution::checkpoints::{
        check_confirmation, confirm_gated_artifact_as, ConfirmError, ConfirmTarget, Confirmer,
    };
    let failed = |error: String| ReportConfirmError {
        report: None,
        error: Box::new(ConfirmError::Failed(error)),
    };
    let db = cairn_core_base::issues::queries::owning_db_for_issue(&orch.db, issue_id)
        .await
        .map_err(|error| failed(error.to_string()))?;
    crate::issues::status::check_done_children(&db, issue_id)
        .await
        .map_err(|refusal| failed(refusal.to_string()))?;
    let Some(report) = pending_report(&db, issue_id).await.map_err(failed)? else {
        return Ok(None);
    };
    let outcome = if dry_run {
        check_confirmation(orch, &report.job_id, confirmer).await
    } else {
        let target = ConfirmTarget {
            artifact_id: matches!(confirmer, Confirmer::RemoteOperator(_))
                .then(|| report.artifact_id.clone()),
            ..Default::default()
        };
        confirm_gated_artifact_as(orch, &report.job_id, confirmer, target)
            .await
            .map(|_| ())
    };
    match outcome {
        Ok(()) => Ok(Some(report)),
        Err(error) => Err(ReportConfirmError {
            report: Some(report),
            error: Box::new(error),
        }),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReportConfirmError {
    pub report: Option<PendingReport>,
    pub error: Box<crate::execution::checkpoints::ConfirmError>,
}

impl ReportConfirmError {
    pub fn is_refusal(&self) -> bool {
        matches!(
            *self.error,
            crate::execution::checkpoints::ConfirmError::Refused(_)
        )
    }
}

impl std::fmt::Display for ReportConfirmError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match (&self.report, self.error.as_ref()) {
            (Some(report), crate::execution::checkpoints::ConfirmError::Refused(refusal)) => {
                write!(
                    f,
                    "Refusing to mark this issue done: its report {} ({}) is waiting for \
                     confirmation, and resolving the issue done confirms it. {refusal}",
                    report.title, report.artifact_uri
                )
            }
            (Some(report), crate::execution::checkpoints::ConfirmError::Unread(unread)) => {
                write!(
                    f,
                    "Refusing to mark this issue done: its report {} ({}) is waiting for \
                     confirmation, and resolving the issue done confirms it. {unread} Read the \
                     report, then resolve the issue again.",
                    report.title, report.artifact_uri
                )
            }
            (_, error) => error.fmt(f),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Disposition {
    Nothing,
    Wait,
    Clear,
    Resolve(String, i64),
}

async fn disposition(db: &LocalDb, execution_id: &str) -> Result<Disposition, String> {
    let execution_id = execution_id.to_string();
    db.read(|conn| {
        let execution_id = execution_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    concat!(
                        "SELECT e.report_resolution_artifact_id, e.status, e.lifecycle, e.issue_id,
                                CASE WHEN resolved_issue.id IS NULL THEN 0
                                     WHEN ",
                        cairn_db::resolved_issue_sql!(),
                        " THEN 1 ELSE 0 END,
                                e.report_resolution_at
                           FROM executions e
                           LEFT JOIN issues resolved_issue ON resolved_issue.id = e.issue_id
                          WHERE e.id = ?1"
                    ),
                    params![execution_id.as_str()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(Disposition::Nothing);
            };
            if row.opt_text(0)?.is_none() {
                return Ok(Disposition::Nothing);
            }
            let (status, lifecycle, issue_id, resolved, confirmed_at) = (
                row.text(1)?,
                row.text(2)?,
                row.opt_text(3)?,
                row.i64(4)? != 0,
                row.opt_i64(5)?,
            );
            let Some(issue_id) = issue_id else {
                return Ok(Disposition::Clear);
            };
            if resolved || lifecycle != "canonical" {
                return Ok(Disposition::Clear);
            }
            Ok(match status.as_str() {
                "complete" => Disposition::Resolve(
                    issue_id,
                    confirmed_at
                        .map_or_else(|| chrono::Utc::now().timestamp_millis(), |at| at * 1000),
                ),
                "running" | "paused" | "pending" | "held" => Disposition::Wait,
                _ => Disposition::Clear,
            })
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn confirmed_report_waiting_on(
    db: &LocalDb,
    job_id: &str,
    artifact_id: &str,
) -> Result<Vec<String>, String> {
    let issue_id = db
        .query_opt_text(
            "SELECT e.issue_id
             FROM jobs j JOIN executions e ON e.id = j.execution_id
             WHERE j.id = ?1 AND e.report_resolution_artifact_id = ?2",
            params![job_id, artifact_id],
        )
        .await
        .map_err(|error| error.to_string())?;
    match issue_id {
        Some(issue_id) => crate::issues::status::unresolved_direct_children(db, &issue_id).await,
        None => Ok(Vec::new()),
    }
}

pub async fn drain(orch: &Orchestrator, execution_id: &str) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id)
        .await
        .map_err(|error| error.to_string())?;
    let issue_id = match disposition(&db, execution_id).await? {
        Disposition::Nothing | Disposition::Wait => return Ok(()),
        Disposition::Clear => return clear_intent(&db, execution_id).await,
        Disposition::Resolve(issue_id, _) => issue_id,
    };
    let issue_db = cairn_core_base::issues::queries::owning_db_for_issue(&orch.db, &issue_id)
        .await
        .map_err(|error| error.to_string())?;
    let Some(guard) = crate::issues::crud::try_lock_resolution(&issue_db, &issue_id) else {
        return Ok(());
    };
    match disposition(&db, execution_id).await? {
        Disposition::Nothing | Disposition::Wait => Ok(()),
        Disposition::Clear => clear_intent(&db, execution_id).await,
        Disposition::Resolve(issue_id, confirmed_at_ms) => {
            use crate::issues::status::{
                resolve_status_held_requested_at, ResolutionActor, ResolutionRefusal,
            };
            match resolve_status_held_requested_at(
                orch,
                &issue_id,
                "done",
                ResolutionActor::System,
                &guard,
                confirmed_at_ms,
            )
            .await
            {
                Ok(_) | Err(ResolutionRefusal::UnresolvedChildren(_)) => Ok(()),
                Err(refusal) => Err(refusal.to_string()),
            }
        }
    }
}

async fn clear_intent(db: &LocalDb, execution_id: &str) -> Result<(), String> {
    db.execute(
        "UPDATE executions
            SET report_resolution_artifact_id = NULL, report_resolution_via = NULL,
                report_resolution_at = NULL, report_resolution_appearance_json = NULL
          WHERE id = ?1",
        params![execution_id],
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(())
}

pub async fn drain_all(orch: &Orchestrator) {
    for db in orch.db.all_dbs().await {
        let pending = db
            .query_all(
                "SELECT id FROM executions
                  WHERE report_resolution_artifact_id IS NOT NULL
                  ORDER BY report_resolution_at",
                (),
                |row| row.text(0),
            )
            .await;
        match pending {
            Ok(ids) => {
                for execution_id in ids {
                    if let Err(error) = drain(orch, &execution_id).await {
                        log::warn!(
                            "Resolving the report of execution {execution_id} done failed: {error}"
                        );
                    }
                }
            }
            Err(error) => log::warn!("Listing pending report resolutions failed: {error}"),
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub const REPORT_RECIPE_YAML: &str = r#"# Minimal proof recipe for the port-based context model (CAIRN-1941, Wave 4).
#
# A single agent owns BOTH of the artifact-bearing context ports:
#   - context-out -> `summary` ArtifactNode (user-gated): the terminal output.
#     Writing it ends the turn; it advances the DAG only after user confirm.
#   - context-self -> `working_notes` ArtifactNode (auto): a living working doc the
#     agent creates and patches across its whole run. It never ends the turn,
#     never advances the DAG, and keeps its own per-name version chain.
#
# This file is the runnable artifact behind the lifecycle test
# (tests/main/ctx_self_lifecycle.rs) and the live ctx-self proof: import it as a
# recipe and run it on a scratch issue to watch an agent write its living doc.
cairnVersion: 1
name: Ctx-self proof
description: An agent owning a terminal context-out artifact and a context-self living doc
trigger: manual
nodes:
- id: trigger-1
  type: trigger
  name: Trigger
  position: 0@0
  config:
    triggerType: manual
    scope: issue
- id: worker-1
  type: agent
  name: Worker
  position: 0@100
  config:
    agent: build
- id: summary-1
  type: artifact
  name: Summary
  position: 0@200
  config:
    artifactType: summary
    confirmPolicy: user
    schema:
      type: object
      required: [result]
      properties:
        result:
          type: string
          description: The terminal result
- id: working-notes-1
  type: artifact
  name: Working notes
  position: 240@100
  config:
    artifactType: working_notes
    confirmPolicy: auto
    schema:
      type: object
      properties:
        note:
          type: string
          description: Current working note
        extra:
          type: string
          description: Additional working detail
edges:
- from: trigger-1@control-out
  to: worker-1@control-in
  type: control
- from: trigger-1@context-out
  to: worker-1@context-in
  type: context
- from: worker-1@context-out
  to: summary-1@context-in
  type: context
- from: worker-1@context-self
  to: working-notes-1@context-in
  type: context
"#;
