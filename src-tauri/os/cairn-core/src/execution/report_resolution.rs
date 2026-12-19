//! A report-ending recipe's confirmed terminal artifact resolves its issue
//! `done`.
//!
//! `done` is the resolution for work that succeeds without landing code: an
//! investigation, a measurement, a profile. Such a recipe ends in an artifact
//! rather than a pull request, so nothing merges and, before this module, the
//! issue sat in `complete` or `waiting` forever, holding its run-queue seat.
//!
//! The trigger is the confirmation, recorded as a durable intent on the
//! execution row (`executions.report_resolution_*`) in the same transaction
//! that confirms the artifact:
//!
//! - under `confirmPolicy: auto`, the terminal write itself
//!   (`mcp::handlers::comments_artifacts`), via `handoff`;
//! - under `user`, the gate owner's confirmation
//!   (`execution::checkpoints::confirm_gated_artifact`), via `confirmation`.
//!
//! [`drain`] turns the intent into the resolution once the execution has
//! finished, through the one door every terminal resolution takes
//! (`issues::status::update_status`). The write that resolves reads the intent
//! back ([`done_record_conn`]) to record which artifact resolved the issue, and
//! clears it in the same transaction.
//!
//! Intent is only ever written at a live confirmation. An issue that finished
//! before this existed is never resolved behind its owner's back: it resolves
//! when an owner marks it done.

use crate::models::{ExecutionSnapshot, RecipeNodeType};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::params;

/// How a `done` resolution came about. Stored as `issues.done_via`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DoneVia {
    /// An auto-confirmed terminal artifact, at the producing node's handoff.
    Handoff,
    /// The gate owner confirmed a `user`-gated terminal artifact.
    Confirmation,
    /// An owner's `status:"done"` patch, with no confirmation behind it.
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

/// The node types whose presence downstream of an artifact means more work
/// follows it, so it is not the end of the recipe.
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

/// The artifact name `producer_node_id` ends the recipe with, when its
/// terminal artifact is a report: the node is an agent whose `context-out`
/// target is an Artifact node with a schema, nothing that does work depends on
/// that artifact or follows the producer, and the snapshot holds no `pr` node.
///
/// The snapshot is the execution's effective graph: branch-target pruning has
/// already been applied to it, so a coordinator whose PR was pruned on a base
/// target is judged on what actually runs.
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
    // Living documents (`context-self`) are the producer's own and never end
    // anything; every other edge out of the producer is considered.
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

/// Every `(producer node, artifact name)` that ends the snapshot in a report.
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

/// Whether the snapshot is a report-ending recipe: it has no `pr` node and at
/// least one producer ends it in a report. On such an issue `merged` can never
/// happen and `done` is the only success it has.
pub fn is_report_recipe(snapshot: &ExecutionSnapshot) -> bool {
    !report_terminals(snapshot).is_empty()
}

/// Whether issue `issue_id`'s canonical execution runs a report-ending recipe.
/// An issue with no canonical execution (nothing filed yet, or only a held
/// filing) is not one: it could still be given a recipe that merges.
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

/// Record the intent to resolve the issue done, when `artifact_id` (just
/// confirmed, in this transaction) is its producer's report terminal on the
/// issue's canonical execution. Returns whether intent was recorded. A thread
/// session's job, a delegated task, a parallel or superseded execution, and
/// any artifact that is not the report terminal record nothing.
pub(crate) async fn note_confirmed_conn(
    conn: &TrackedConnection,
    artifact_id: &str,
    via: DoneVia,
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
    conn.execute(
        "UPDATE executions
            SET report_resolution_artifact_id = ?2, report_resolution_via = ?3,
                report_resolution_at = ?4
          WHERE id = ?1",
        params![
            execution_id.as_str(),
            artifact_id,
            via.as_str(),
            chrono::Utc::now().timestamp()
        ],
    )
    .await?;
    Ok(true)
}

/// What a `done` resolution records on the issue row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DoneRecord {
    pub artifact_uri: Option<String>,
    pub title: Option<String>,
    pub via: DoneVia,
}

/// What the `done` resolution of `issue_id` records, read in the write that
/// resolves it. The canonical execution's recorded intent names the artifact
/// and how it was confirmed, and is cleared here. With no intent (a manual
/// patch) the record is the canonical execution's latest confirmed report
/// terminal, if there is one.
pub(crate) async fn done_record_conn(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<DoneRecord> {
    let mut rows = conn
        .query(
            "SELECT id, report_resolution_artifact_id, report_resolution_via
               FROM executions WHERE issue_id = ?1 AND lifecycle = 'canonical'
              ORDER BY seq DESC LIMIT 1",
            params![issue_id],
        )
        .await?;
    let canonical = match rows.next().await? {
        Some(row) => Some((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
        None => None,
    };
    drop(rows);
    let Some((execution_id, intent_artifact, intent_via)) = canonical else {
        return Ok(DoneRecord {
            artifact_uri: None,
            title: None,
            via: DoneVia::Manual,
        });
    };
    if let Some(artifact_id) = intent_artifact {
        conn.execute(
            "UPDATE executions
                SET report_resolution_artifact_id = NULL, report_resolution_via = NULL,
                    report_resolution_at = NULL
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
    })
}

/// The newest confirmed version of any report terminal on `execution_id`.
async fn latest_confirmed_report_conn(
    conn: &TrackedConnection,
    execution_id: &str,
) -> DbResult<Option<String>> {
    let Some(snapshot) =
        cairn_workflow::inputs::load_execution_snapshot_conn(conn, execution_id).await?
    else {
        return Ok(None);
    };
    let mut newest: Option<(i64, String)> = None;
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
            let (id, at) = (row.text(0)?, row.i64(1)?);
            if newest.as_ref().is_none_or(|(best, _)| at > *best) {
                newest = Some((at, id));
            }
        }
    }
    Ok(newest.map(|(_, id)| id))
}

/// The canonical URI and display title of artifact `artifact_id`: its
/// producing node's home plus the name it is stored under, and its `title`
/// field, falling back to that name.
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

/// The unconfirmed report terminal waiting on issue `issue_id`'s gate: the
/// producing job and the artifact's canonical URI. `None` when the canonical
/// execution has no report terminal awaiting confirmation.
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
            artifact_uri: artifact_uri.unwrap_or(artifact_id),
            title: title.unwrap_or(name),
        }));
    }
    Ok(None)
}

/// A report terminal awaiting its gate owner's confirmation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingReport {
    pub job_id: String,
    pub artifact_uri: String,
    pub title: String,
}

/// [`pending_report_conn`] against the issue's owning database.
pub async fn pending_report(db: &LocalDb, issue_id: &str) -> Result<Option<PendingReport>, String> {
    let issue_id = issue_id.to_string();
    db.read(|conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move { pending_report_conn(conn, &issue_id).await })
    })
    .await
    .map_err(|error| error.to_string())
}

/// Resolving an issue `done` while its report still waits on its gate is the
/// gate owner's act: confirm the report as `confirmer`, exactly as the
/// artifact's own `confirmed:true` patch would, so the confirmation is what the
/// resolution records. Returns the report confirmed, or `None` when no report
/// was waiting. A confirmer who may not confirm is refused with the gate's
/// refusal, which names who may; nothing is written. With `dry_run` the
/// authorization is checked and nothing is confirmed.
pub async fn confirm_pending_report(
    orch: &crate::orchestrator::Orchestrator,
    issue_id: &str,
    confirmer: &crate::execution::checkpoints::Confirmer,
    dry_run: bool,
) -> Result<Option<PendingReport>, ReportConfirmError> {
    use crate::execution::checkpoints::{check_confirmation, confirm_gated_artifact, ConfirmError};
    let failed = |error: String| ReportConfirmError {
        report: None,
        error: Box::new(ConfirmError::Failed(error)),
    };
    let db = cairn_core_base::issues::queries::owning_db_for_issue(&orch.db, issue_id)
        .await
        .map_err(|error| failed(error.to_string()))?;
    let Some(report) = pending_report(&db, issue_id).await.map_err(failed)? else {
        return Ok(None);
    };
    let outcome = if dry_run {
        check_confirmation(orch, &report.job_id, confirmer).await
    } else {
        confirm_gated_artifact(orch, &report.job_id, confirmer, None)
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

/// Why [`confirm_pending_report`] did not confirm: the gate's own error, with
/// the report it concerned when one was found.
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

/// What the drain should do with an execution's recorded intent.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Disposition {
    /// No intent is recorded.
    Nothing,
    /// The execution is still running another branch; keep the intent.
    Wait,
    /// The intent can no longer resolve anything; clear it.
    Clear,
    /// Resolve this issue done, as asked for when the report was confirmed
    /// (milliseconds).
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

/// Turn `execution_id`'s recorded intent into the issue's `done` resolution
/// when the execution has finished, or clear it when it never can. Idempotent:
/// an execution with no intent is a single indexed read.
///
/// A drain never waits for the issue's resolution guard. While someone holds
/// it, the issue is being resolved or torn down, and the drain returns with
/// the intent still recorded: the gate sweep's [`drain_all`], at least once a
/// minute, gives it another look. Every sweep of an execution drains it, so
/// a drain that queued on the guard instead would settle the same resolution
/// once for each sweep that arrived while it ran.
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
    // Read again under the guard: whoever held it may have resolved the issue.
    match disposition(&db, execution_id).await? {
        Disposition::Nothing | Disposition::Wait => Ok(()),
        Disposition::Clear => clear_intent(&db, execution_id).await,
        Disposition::Resolve(issue_id, confirmed_at_ms) => {
            crate::issues::status::resolve_status_held_requested_at(
                orch,
                &issue_id,
                "done",
                crate::issues::status::ResolutionActor::System,
                &guard,
                confirmed_at_ms,
            )
            .await
            .map(|_| ())
            .map_err(|refusal| refusal.to_string())
        }
    }
}

/// Clear `execution_id`'s recorded intent: it can no longer resolve anything.
async fn clear_intent(db: &LocalDb, execution_id: &str) -> Result<(), String> {
    db.execute(
        "UPDATE executions
            SET report_resolution_artifact_id = NULL, report_resolution_via = NULL,
                report_resolution_at = NULL
          WHERE id = ?1",
        params![execution_id],
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(())
}

/// [`drain`] every execution holding intent, in every open database: the boot
/// recovery for an intent recorded just before the host stopped, and the retry
/// for one whose drain failed. Each gate-sweep pass starts it beside the loop
/// (`gates::pulse::spawn_report_drain`), never inside the pass, because a
/// resolution's settlement can outlast many passes.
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

/// A report-ending recipe for core's unit tests: one agent whose gated
/// `context-out` artifact ends the recipe, beside a `context-self` living doc.
#[cfg(any(test, feature = "test-utils"))]
pub const REPORT_RECIPE_YAML: &str = r#"# Minimal proof recipe for the port-based context model (CAIRN-1941, Wave 4).
#
# A single agent owns BOTH of the artifact-bearing context ports:
#   - context-out -> `summary` ArtifactNode (user-gated): the terminal output.
#     Writing it ends the turn; it advances the DAG only after user confirm.
#   - context-self -> `scratch` ArtifactNode (auto): a living working doc the
#     agent creates and patches across its whole run. It never ends the turn,
#     never advances the DAG, and keeps its own per-name version chain.
#
# This file is the runnable artifact behind the lifecycle test
# (tests/ctx_self_lifecycle.rs) and the live ctx-self proof: import it as a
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
- id: scratch-1
  type: artifact
  name: Scratch
  position: 240@100
  config:
    artifactType: scratch
    confirmPolicy: auto
    schema:
      type: object
      properties:
        note:
          type: string
          description: Current working note
        extra:
          type: string
          description: Additional scratch detail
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
  to: scratch-1@context-in
  type: context
"#;

#[cfg(test)]
#[path = "report_resolution_tests.rs"]
mod tests;
