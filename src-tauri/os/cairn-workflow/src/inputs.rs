use crate::advancement::{ArtifactInputSource, InputDelivery, ResolvedInput};
use crate::dag::{recipe_edge_to_db, recipe_node_to_db};
use crate::db_records::{DbJob, DbRecipeEdge, DbRecipeNode};
use crate::models::{ExecutionSnapshot, OutputSchema, OutputSchemaInfo, RecipeNode};
use crate::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use std::collections::HashMap;
use std::sync::Arc;
fn db_error(context: &str, error: DbError) -> String {
    format!("{context}: {error}")
}

pub async fn load_execution_snapshot_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<Option<ExecutionSnapshot>> {
    let mut rows = conn
        .query(
            "SELECT snapshot FROM executions WHERE id = ?1",
            (execution_id,),
        )
        .await?;
    let snapshot_json = rows
        .next()
        .await?
        .map(|row| row.opt_text(0))
        .transpose()?
        .flatten();
    match snapshot_json {
        Some(json) => crate::snapshot_migrate::load_conn(conn, execution_id, &json)
            .await
            .map(Some),
        None => Ok(None),
    }
}

async fn require_execution_snapshot_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<ExecutionSnapshot> {
    load_execution_snapshot_conn(conn, execution_id)
        .await?
        .ok_or_else(|| DbError::Row(format!("Execution has no snapshot: {execution_id}")))
}

/// The continuity posture this execution was launched with — what it does with
/// committed work earlier executions of the same issue left behind.
///
/// Degrades to the default rather than failing: an execution whose snapshot
/// cannot be read has bigger problems than continuity, and refusing to prepare
/// over it would turn a display-layer fault into a dead job.
pub async fn load_execution_continuity(
    db: Arc<LocalDb>,
    execution_id: String,
) -> Result<crate::models::Continuity, String> {
    db.read(|conn| {
        let execution_id = execution_id.clone();
        Box::pin(async move {
            Ok(load_execution_snapshot_conn(conn, &execution_id)
                .await?
                .map(|snapshot| snapshot.continuity)
                .unwrap_or_default())
        })
    })
    .await
    .map_err(|e| db_error("Failed to load execution continuity", e))
}

pub async fn load_nodes_from_execution(
    db: Arc<LocalDb>,
    execution_id: String,
) -> Result<Vec<DbRecipeNode>, String> {
    db.read(|conn| {
        let execution_id = execution_id.clone();
        Box::pin(async move {
            let snapshot = require_execution_snapshot_conn(conn, &execution_id).await?;
            let recipe_id = &snapshot.recipe.id;
            Ok(snapshot
                .recipe
                .nodes
                .iter()
                .map(|node| recipe_node_to_db(node, recipe_id))
                .collect())
        })
    })
    .await
    .map_err(|e| db_error("Failed to load execution nodes", e))
}

fn snapshot_edges_to_db(snapshot: &ExecutionSnapshot) -> Vec<DbRecipeEdge> {
    let recipe_id = &snapshot.recipe.id;
    snapshot
        .recipe
        .edges
        .iter()
        .map(|edge| recipe_edge_to_db(edge, recipe_id))
        .collect()
}

pub async fn resolve_inputs_and_schema(
    db: Arc<LocalDb>,
    job: DbJob,
) -> Result<(Vec<ResolvedInput>, Option<OutputSchemaInfo>), String> {
    db.read(|conn| {
        let job = job.clone();
        Box::pin(async move {
            let inputs = resolve_job_inputs_conn(conn, &job).await?;
            let schema = if let (Some(node_id), Some(execution_id)) =
                (&job.recipe_node_id, &job.execution_id)
            {
                find_downstream_artifact_schema_conn(conn, node_id, execution_id).await?
            } else {
                None
            };
            Ok((inputs, schema))
        })
    })
    .await
    .map_err(|e| db_error("Failed to resolve job inputs", e))
}

pub async fn find_job_downstream_artifact_schema(
    db: Arc<LocalDb>,
    job: DbJob,
) -> Result<Option<OutputSchemaInfo>, String> {
    db.read(|conn| {
        let job = job.clone();
        Box::pin(async move {
            if let (Some(node_id), Some(execution_id)) = (&job.recipe_node_id, &job.execution_id) {
                find_downstream_artifact_schema_conn(conn, node_id, execution_id).await
            } else {
                Ok(None)
            }
        })
    })
    .await
    .map_err(|e| db_error("Failed to resolve artifact schema", e))
}

async fn resolve_job_inputs_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job: &DbJob,
) -> DbResult<Vec<ResolvedInput>> {
    let Some(node_id) = job.recipe_node_id.as_deref() else {
        return Ok(vec![]);
    };
    let Some(execution_id) = job.execution_id.as_deref() else {
        return Ok(vec![]);
    };

    let snapshot = require_execution_snapshot_conn(conn, execution_id).await?;
    let all_nodes: Vec<DbRecipeNode> = snapshot
        .recipe
        .nodes
        .iter()
        .map(|node| recipe_node_to_db(node, &snapshot.recipe.id))
        .collect();
    let all_edges = snapshot_edges_to_db(&snapshot);
    let node_map: HashMap<&str, &DbRecipeNode> = all_nodes
        .iter()
        .map(|node| (node.id.as_str(), node))
        .collect();
    let context_edges: Vec<&DbRecipeEdge> = all_edges
        .iter()
        .filter(|edge| edge.target_node_id == node_id && edge.edge_type == "context")
        .collect();
    // Typed view of the snapshot nodes, for ArtifactNode source resolution.
    let rnode_map: HashMap<&str, &RecipeNode> = snapshot
        .recipe
        .nodes
        .iter()
        .map(|node| (node.id.as_str(), node))
        .collect();

    let mut inputs = Vec::new();
    for edge in context_edges {
        let Some(source_node) = node_map.get(edge.source_node_id.as_str()).copied() else {
            continue;
        };

        if source_node.node_type == "trigger" {
            inputs.push(build_trigger_context_conn(conn, &snapshot, job).await?);
            continue;
        }

        if source_node.node_type == "context" {
            if let Some(config_str) = &source_node.config {
                if let Ok(config) = serde_json::from_str::<serde_json::Value>(config_str) {
                    if let Some(content) = config.get("content").and_then(|value| value.as_str()) {
                        inputs.push(ResolvedInput {
                            artifact_type: "context".to_string(),
                            data: serde_json::json!({
                                "content": content,
                                "title": source_node.name
                            }),
                            source: None,
                        });
                    }
                }
            }
            continue;
        }

        // The port the edge lands on decides whether the consumer is given the
        // artifact's content or only its identity.
        let delivery = if edge.target_handle == crate::models::CONTEXT_REF_HANDLE {
            InputDelivery::Reference
        } else {
            InputDelivery::Content
        };

        if source_node.node_type == "artifact" {
            // Port model: the consumer reads from an ArtifactNode. Load the
            // PRODUCER's artifact (whoever's context-out targets this node), keyed
            // by the ArtifactNode's name. A literal-content ArtifactNode with no
            // producer contributes its static content instead.
            if let Some(input) = load_artifact_node_input_conn(
                conn,
                execution_id,
                &rnode_map,
                &all_edges,
                edge.source_node_id.as_str(),
                delivery,
            )
            .await?
            {
                inputs.push(input);
            }
            continue;
        }

        // An Instruction node's content is injected into the running node's
        // SYSTEM PROMPT (resolve_instruction_prompt_conn), never delivered as a
        // job input. It runs no job, so skip it explicitly rather than falling
        // through to a doomed live-job load that would log a spurious "source job
        // not found" warning on every resolve.
        if source_node.node_type == "instruction" {
            continue;
        }

        let Some(source_job) = crate::db_records::load_live_job_by_execution_node_conn(
            conn,
            execution_id,
            &edge.source_node_id,
        )
        .await?
        else {
            log::warn!(
                "Source job for node '{}' not found, skipping input",
                edge.source_node_id
            );
            continue;
        };

        // Direct agent→consumer context edge (no intermediate ArtifactNode). The
        // producer stores its terminal artifact under its resolved CONTRACT name
        // (e.g. `create-pr`), never under the raw edge handle (`context-out`).
        // Key the load by that name, and pass the producer's context-self
        // living-doc names so the latest-across-job fallback can never serve a
        // patched, higher-versioned ctx-self doc as this consumer's terminal
        // input in place of the real terminal artifact (CAIRN-1953).
        let terminal_name = find_downstream_artifact_schema_with_snapshot_conn(
            conn,
            &snapshot,
            edge.source_node_id.as_str(),
        )
        .await?
        .and_then(|info| info.artifact_name);
        let ctx_self_names = ctx_self_artifact_names(&snapshot, edge.source_node_id.as_str());
        let load_name = terminal_name
            .as_deref()
            .unwrap_or(edge.source_handle.as_str());

        if let Some(stored) =
            load_artifact_for_edge_conn(conn, &source_job.id, load_name, &ctx_self_names).await?
        {
            if let Some(input) = artifact_input_conn(conn, &source_job.id, stored, delivery).await?
            {
                inputs.push(input);
            }
        } else if source_job.status == "complete" {
            let last_msg = load_last_assistant_message_conn(conn, &source_job.id).await?;
            if let Some(content) = last_msg {
                inputs.push(ResolvedInput {
                    artifact_type: "task_output".to_string(),
                    data: serde_json::json!({
                        "source_node": source_node.name,
                        "content": content,
                    }),
                    source: None,
                });
            }
        }
    }

    Ok(inputs)
}

/// Resolve a consumer's input from an ArtifactNode on its `context-in` or
/// `context-ref` edge.
///
/// The producer is whoever's `context-out` or `context-self` edge targets this
/// ArtifactNode; load that producer's artifact keyed by the ArtifactNode's
/// `name` (its stored `output_name`). A `context-self` living doc (a Lead's
/// plan) is loaded by that exact name only: the producer's other artifacts are
/// never a stand-in for it, so a plan not yet written resolves to nothing
/// rather than to the producer's `create-pr`. When the ArtifactNode has no
/// producer but carries inline literal `content`, it is a static input document
/// (the collapsed Context node).
async fn load_artifact_node_input_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
    rnode_map: &HashMap<&str, &RecipeNode>,
    all_edges: &[DbRecipeEdge],
    artifact_node_id: &str,
    delivery: InputDelivery,
) -> DbResult<Option<ResolvedInput>> {
    let Some(artifact_node) = rnode_map.get(artifact_node_id).copied() else {
        return Ok(None);
    };
    let cfg = artifact_node.artifact_config.as_ref();
    let name = cfg
        .map(|c| c.name.clone())
        .filter(|n| !n.is_empty())
        .unwrap_or_default();

    // Producer = the node whose context-out (terminal) or context-self (living
    // doc) edge targets this ArtifactNode.
    let producer_edge = |handle: &str| {
        all_edges.iter().find(|edge| {
            edge.edge_type == "context"
                && edge.source_handle == handle
                && edge.target_node_id == artifact_node_id
        })
    };
    let producer = producer_edge(crate::models::CONTEXT_OUT_HANDLE)
        .map(|edge| (edge.source_node_id.clone(), false))
        .or_else(|| {
            producer_edge(crate::models::CONTEXT_SELF_HANDLE)
                .map(|edge| (edge.source_node_id.clone(), true))
        });

    if let Some((producer_id, living_doc)) = producer {
        if let Some(producer_job) = crate::db_records::load_live_job_by_execution_node_conn(
            conn,
            execution_id,
            &producer_id,
        )
        .await?
        {
            let stored = if living_doc {
                // A resume gate's pending version is not the plan of record
                // until its gate owner confirms it.
                let confirmed_only =
                    cfg.is_some_and(|c| c.confirm_policy == crate::models::ConfirmPolicy::User);
                load_artifact_by_name_conn(conn, &producer_job.id, &name, confirmed_only).await?
            } else {
                let ctx_self_names = ctx_self_names_from_edges(rnode_map, all_edges, &producer_id);
                load_artifact_for_edge_conn(conn, &producer_job.id, &name, &ctx_self_names).await?
            };
            if let Some(stored) = stored {
                return artifact_input_conn(conn, &producer_job.id, stored, delivery).await;
            }
        }
        return Ok(None);
    }

    // No producer: a literal-content ArtifactNode is a static input document.
    if let Some(content) = cfg.and_then(|c| c.content.as_ref()) {
        return Ok(Some(ResolvedInput {
            artifact_type: "context".to_string(),
            data: serde_json::json!({
                "content": content,
                "title": artifact_node.name,
            }),
            source: None,
        }));
    }

    Ok(None)
}

async fn build_trigger_context_conn(
    conn: &cairn_db::storage::TrackedConnection,
    snapshot: &ExecutionSnapshot,
    job: &DbJob,
) -> DbResult<ResolvedInput> {
    let mut data = serde_json::json!({});
    let event_payload = snapshot.trigger_context.event_payload.clone();
    if let Some(payload) = event_payload.as_ref() {
        data["event"] = payload.clone();
    }

    let is_accumulated = event_payload
        .as_ref()
        .and_then(|payload| payload.get("accumulated"))
        .and_then(|value| value.as_bool())
        .unwrap_or(false);

    if is_accumulated {
        if let Some(events) = event_payload
            .as_ref()
            .and_then(|payload| payload.get("events"))
            .and_then(|value| value.as_array())
        {
            let mut issues = Vec::new();
            let mut seen_issues = std::collections::HashSet::new();
            for event in events {
                let issue_number = event.get("issueNumber").and_then(|value| value.as_i64());
                let project_key = event
                    .get("projectKey")
                    .and_then(|value| value.as_str())
                    .unwrap_or("");
                if let Some(number) = issue_number {
                    let key = format!("{}:{}", project_key, number);
                    if seen_issues.insert(key) {
                        if let Some((id, title, description)) =
                            load_issue_by_project_key_number_conn(conn, project_key, number as i32)
                                .await?
                        {
                            issues.push(serde_json::json!({
                                "id": id,
                                "key": format!("{}/{}", project_key, number),
                                "title": title,
                                "description": description,
                            }));
                        }
                    }
                }
            }
            if !issues.is_empty() {
                data["issues"] = serde_json::json!(issues);
            }
        }
    } else if let Some(issue_id) = &job.issue_id {
        if let Some((title, description)) =
            load_issue_title_description_conn(conn, issue_id).await?
        {
            data["issue"] = serde_json::json!({
                "id": issue_id,
                "title": title,
                "description": description,
                "kind": "issue",
            });
        }
    }

    Ok(ResolvedInput {
        artifact_type: "trigger_context".to_string(),
        data,
        source: None,
    })
}

async fn load_issue_by_project_key_number_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_key: &str,
    issue_number: i32,
) -> DbResult<Option<(String, String, Option<String>)>> {
    let mut rows = conn
        .query(
            "SELECT issues.id, issues.title, issues.description
             FROM issues
             INNER JOIN projects ON projects.id = issues.project_id
             WHERE projects.key = ?1 AND issues.number = ?2",
            params![project_key, issue_number],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| Ok::<_, DbError>((row.text(0)?, row.text(1)?, row.opt_text(2)?)))
        .transpose()
}

/// Load an issue title and description for prompt context.
async fn load_issue_title_description_conn(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<Option<(String, Option<String>)>> {
    let mut rows = conn
        .query(
            "SELECT title, description FROM issues WHERE id = ?1",
            (issue_id,),
        )
        .await?;
    rows.next()
        .await?
        .map(|row| Ok::<_, DbError>((row.text(0)?, row.opt_text(1)?)))
        .transpose()
}

/// The producer's `context-self` living-doc artifact names. These are never a
/// consumer's terminal input, so they are excluded from the latest-across-job
/// fallback in [`load_artifact_for_edge_conn`].
fn ctx_self_artifact_names(snapshot: &ExecutionSnapshot, node_id: &str) -> Vec<String> {
    resolve_ctx_self_schemas_with_snapshot(snapshot, node_id)
        .into_iter()
        .filter_map(|info| info.artifact_name)
        .collect()
}

/// `context-self` artifact names for a producer node, computed directly from the
/// snapshot edges and typed node map (used on the ArtifactNode path, where the
/// full [`ExecutionSnapshot`] isn't threaded through).
fn ctx_self_names_from_edges(
    rnode_map: &HashMap<&str, &RecipeNode>,
    all_edges: &[DbRecipeEdge],
    node_id: &str,
) -> Vec<String> {
    all_edges
        .iter()
        .filter(|edge| {
            edge.edge_type == "context"
                && edge.source_node_id == node_id
                && edge.source_handle == crate::models::CONTEXT_SELF_HANDLE
        })
        .filter_map(|edge| rnode_map.get(edge.target_node_id.as_str()).copied())
        .filter_map(|node| node.artifact_config.as_ref())
        .map(|cfg| cfg.name.clone())
        .filter(|name| !name.is_empty())
        .collect()
}

/// The latest stored version of a producer's artifact, as a consumer edge loaded
/// it.
#[derive(Debug)]
struct StoredArtifact {
    artifact_type: String,
    data: String,
    version: i64,
    output_name: Option<String>,
}

/// Build the consumer's input from a loaded artifact version, naming the version
/// and URI it came from. A by-reference input with no addressable identity (a
/// legacy unnamed row, or a producer with no home URI) has nothing to point at,
/// so it contributes nothing rather than a pointer that resolves nowhere.
async fn artifact_input_conn(
    conn: &cairn_db::storage::TrackedConnection,
    producer_job_id: &str,
    stored: StoredArtifact,
    delivery: InputDelivery,
) -> DbResult<Option<ResolvedInput>> {
    let source = match stored.output_name.filter(|name| !name.is_empty()) {
        Some(output_name) => cairn_db::lineage::home_uri_for_job_conn(conn, producer_job_id)
            .await?
            .map(|home| ArtifactInputSource {
                producer_job_id: producer_job_id.to_string(),
                uri: format!("{home}/{output_name}"),
                output_name,
                version: stored.version,
                delivery,
            }),
        None => None,
    };
    if delivery == InputDelivery::Reference && source.is_none() {
        return Ok(None);
    }
    Ok(Some(ResolvedInput {
        artifact_type: stored.artifact_type,
        data: serde_json::from_str(&stored.data).unwrap_or_default(),
        source,
    }))
}

/// Load a producer's artifact for a consumer edge.
///
/// Match first by the resolved artifact `output_name` (the terminal/ArtifactNode
/// contract name). If that misses, fall back to the latest artifact across the
/// job — but never one whose `output_name` is in `exclude_from_fallback`. That
/// exclusion carries the producer's `context-self` living-doc names so a patched,
/// higher-versioned ctx-self doc (e.g. `plan`) can never be served as a
/// consumer's terminal input in place of the real terminal artifact (e.g.
/// `create-pr`).
async fn load_artifact_for_edge_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    output_name: &str,
    exclude_from_fallback: &[String],
) -> DbResult<Option<StoredArtifact>> {
    if let Some(exact) = load_artifact_by_name_conn(conn, job_id, output_name, false).await? {
        return Ok(Some(exact));
    }

    let mut fallback = conn
        .query(
            "SELECT artifact_type, data, version, output_name FROM artifacts
             WHERE job_id = ?1 ORDER BY version DESC",
            (job_id,),
        )
        .await?;
    while let Some(row) = fallback.next().await? {
        if let Some(name) = row.opt_text(3)? {
            if exclude_from_fallback
                .iter()
                .any(|excluded| excluded == &name)
            {
                continue;
            }
        }
        return Ok(Some(stored_artifact(&row)?));
    }

    Ok(None)
}

/// The latest stored version of a producer's artifact named exactly
/// `output_name`, with no fallback to any other name; only a confirmed version
/// when `confirmed_only`.
async fn load_artifact_by_name_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    output_name: &str,
    confirmed_only: bool,
) -> DbResult<Option<StoredArtifact>> {
    let mut exact = conn
        .query(
            "SELECT artifact_type, data, version, output_name FROM artifacts
             WHERE job_id = ?1 AND output_name = ?2 AND (?3 = 0 OR confirmed != 0)
             ORDER BY version DESC LIMIT 1",
            params![job_id, output_name, i64::from(confirmed_only)],
        )
        .await?;
    match exact.next().await? {
        Some(row) => Ok(Some(stored_artifact(&row)?)),
        None => Ok(None),
    }
}

fn stored_artifact(row: &cairn_db::turso::Row) -> DbResult<StoredArtifact> {
    Ok(StoredArtifact {
        artifact_type: row.text(0)?,
        data: row.text(1)?,
        version: row.i64(2)?,
        output_name: row.opt_text(3)?,
    })
}

async fn load_last_assistant_message_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT events.data
             FROM runs
             INNER JOIN events ON events.run_id = runs.id
             WHERE runs.job_id = ?1 AND events.event_type = 'assistant'
             ORDER BY events.sequence DESC LIMIT 1",
            (job_id,),
        )
        .await?;
    let data_json = crate::storage::next_text(&mut rows, 0).await?;
    // Workflow context consumes the durable text field; parsing a provider's
    // complete transcript envelope belongs to cairn-session.
    Ok(data_json.and_then(|data| {
        serde_json::from_str::<serde_json::Value>(&data)
            .ok()
            .and_then(|event| {
                event
                    .get("content")
                    .and_then(|content| content.as_str())
                    .map(str::to_owned)
            })
    }))
}

pub async fn find_downstream_artifact_schema_conn(
    conn: &cairn_db::storage::TrackedConnection,
    node_id: &str,
    execution_id: &str,
) -> DbResult<Option<OutputSchemaInfo>> {
    let snapshot = require_execution_snapshot_conn(conn, execution_id).await?;
    find_downstream_artifact_schema_with_snapshot_conn(conn, &snapshot, node_id).await
}

/// Resolve a node's effective terminal output contract against an already-loaded
/// snapshot.
///
/// Port model: the contract is the schema of the node's terminal `context-out`
/// edge target — an [`ArtifactNode`](crate::models::ArtifactNodeConfig) (carrying
/// `name` + `schema` + `confirm_policy`) or an `action`/`pr` input port. A
/// `context-out` edge may also fan out directly to agent consumers; those edges
/// carry the produced artifact as input but do not declare the terminal contract.
/// `Some` here means "this node was told to produce a terminal artifact"; the
/// job-completion gate keys on exactly that.
///
/// Back-compat: old execution snapshots predate ArtifactNodes and carry an inline
/// agent/action `outputSchema` plus a direct `context-out` edge to the consumer.
/// When no ctx-out target carries a schema (for example it points straight at
/// another agent), the node's own inline `outputSchema` is the contract. Splitting
/// the snapshot load out lets the recompute sweep reuse its loaded snapshot.
pub async fn find_downstream_artifact_schema_with_snapshot_conn(
    conn: &cairn_db::storage::TrackedConnection,
    snapshot: &ExecutionSnapshot,
    node_id: &str,
) -> DbResult<Option<OutputSchemaInfo>> {
    let node_map: HashMap<&str, &RecipeNode> = snapshot
        .recipe
        .nodes
        .iter()
        .map(|node| (node.id.as_str(), node))
        .collect();

    // Port model: follow context-out edges until one declares a terminal schema.
    // Direct agent consumers are fanout inputs, not terminal contract targets, so
    // they are skipped rather than making contract resolution depend on edge order.
    for edge in snapshot.recipe.edges.iter().filter(|edge| {
        edge.edge_type.to_string() == "context"
            && edge.source_node_id == node_id
            && edge.source_handle == crate::models::CONTEXT_OUT_HANDLE
    }) {
        if let Some(info) =
            resolve_ctx_out_target_schema(conn, &node_map, &edge.target_node_id).await?
        {
            return Ok(Some(info));
        }
    }

    // Back-compat: a pre-port snapshot carries the contract inline on the node.
    legacy_own_output_schema(&node_map, node_id)
}

/// Resolve the terminal contract carried by a `context-out` edge's target: an
/// ArtifactNode's typed schema, or an `action`/`pr` node's input port. A `pr`
/// target always auto-confirms — the PR lifecycle (open → merge/close) is the
/// human gate, never a pre-PR artifact confirmation (CAIRN-1219). An ArtifactNode
/// with no `schema` (a pure literal-content input document) is not a terminal
/// contract.
async fn resolve_ctx_out_target_schema(
    conn: &cairn_db::storage::TrackedConnection,
    node_map: &HashMap<&str, &RecipeNode>,
    target_node_id: &str,
) -> DbResult<Option<OutputSchemaInfo>> {
    let Some(target) = node_map.get(target_node_id) else {
        return Ok(None);
    };
    match target.node_type.to_string().as_str() {
        "artifact" => {
            let Some(cfg) = target.artifact_config.as_ref() else {
                return Ok(None);
            };
            let Some(schema) = cfg.schema.as_ref() else {
                return Ok(None);
            };
            Ok(Some(OutputSchemaInfo {
                schema: artifact_node_output_schema(schema),
                artifact_name: Some(cfg.name.clone()).filter(|n| !n.is_empty()),
                confirm_policy: cfg.confirm_policy,
                tool_name: None,
                description: None,
            }))
        }
        "action" | "pr" => {
            let Some(action_cfg) = target.action_config.as_ref() else {
                return Ok(None);
            };
            if let Some(input_schema) = action_cfg.input_schema.as_ref() {
                if let Some(mut info) = extract_schema_from_slot_config(input_schema)? {
                    if target.node_type.to_string() == "pr" {
                        info.confirm_policy = crate::models::ConfirmPolicy::Auto;
                    }
                    return Ok(Some(info));
                }
            }
            // Legacy `create_pr`-style action referencing an action_config row.
            let action_config_id = action_cfg.action_config_id.clone().or_else(|| {
                (!action_cfg.action.is_empty()).then(|| format!("builtin:{}", action_cfg.action))
            });
            if let Some(action_config_id) = action_config_id {
                return load_action_config_schema_conn(conn, &action_config_id).await;
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

fn artifact_node_output_schema(schema: &serde_json::Value) -> OutputSchema {
    match schema {
        serde_json::Value::String(preset) => OutputSchema::Preset(preset.clone()),
        inline => OutputSchema::Custom(inline.clone()),
    }
}

/// Back-compat resolver for pre-port snapshots: the node's own inline output
/// schema (agent or action). Returns `None` for the new authored model, where
/// agents carry no inline `outputSchema`.
fn legacy_own_output_schema(
    node_map: &HashMap<&str, &RecipeNode>,
    node_id: &str,
) -> DbResult<Option<OutputSchemaInfo>> {
    let Some(node) = node_map.get(node_id) else {
        return Ok(None);
    };
    let own = match node.node_type.to_string().as_str() {
        "agent" => node
            .agent_config
            .as_ref()
            .and_then(|c| c.output_schema.as_ref()),
        "action" => node
            .action_config
            .as_ref()
            .and_then(|c| c.output_schema.as_ref()),
        _ => None,
    };
    match own {
        Some(schema) => extract_schema_from_slot_config(schema),
        None => Ok(None),
    }
}

/// Enumerate a node's `context-self` living-doc targets: the ArtifactNodes the
/// node owns and patches across its life. Each carries its own name, schema and
/// confirm policy; they are NOT the terminal contract and never complete the
/// job. A `user` policy makes the target a resume gate, whose writes park their
/// producer until the gate owner answers. ArtifactNodes with no schema are
/// skipped (nothing to validate).
pub async fn resolve_ctx_self_schemas_conn(
    conn: &cairn_db::storage::TrackedConnection,
    node_id: &str,
    execution_id: &str,
) -> DbResult<Vec<OutputSchemaInfo>> {
    let snapshot = require_execution_snapshot_conn(conn, execution_id).await?;
    Ok(resolve_ctx_self_schemas_with_snapshot(&snapshot, node_id))
}

pub fn resolve_ctx_self_schemas_with_snapshot(
    snapshot: &ExecutionSnapshot,
    node_id: &str,
) -> Vec<OutputSchemaInfo> {
    let node_map: HashMap<&str, &RecipeNode> = snapshot
        .recipe
        .nodes
        .iter()
        .map(|node| (node.id.as_str(), node))
        .collect();
    snapshot
        .recipe
        .edges
        .iter()
        .filter(|edge| {
            edge.edge_type.to_string() == "context"
                && edge.source_node_id == node_id
                && edge.source_handle == crate::models::CONTEXT_SELF_HANDLE
        })
        .filter_map(|edge| {
            let target = node_map.get(edge.target_node_id.as_str())?;
            let cfg = target.artifact_config.as_ref()?;
            let schema = cfg.schema.as_ref()?;
            Some(OutputSchemaInfo {
                schema: artifact_node_output_schema(schema),
                artifact_name: Some(cfg.name.clone()).filter(|n| !n.is_empty()),
                confirm_policy: cfg.confirm_policy,
                tool_name: None,
                description: None,
            })
        })
        .collect()
}

/// Derive whether an agent node is "long-running" — settles `Idle` at clean
/// turn-end instead of `Complete` — from the execution's recipe topology, not
/// from any node flag. A node is long-running iff ALL hold:
///   (a) it declares no resolvable output contract (`requires_output == false`,
///       the caller's already-computed fact — its own schema or one inherited via
///       a context-out edge);
///   (b) it has no outgoing control edge (it is a control-terminal); and
///   (c) the recipe contains no terminal action node — no `pr` node and no
///       `action` node anywhere — and the execution stewards no upstream PR
///       (`snapshot.contribution`), whose operator-accepted `update` push is
///       the terminal action that replaced the pruned PR step.
///
/// Intuitively: a standing recipe is one whose shape has no terminal action, so
/// its final contract-less control-terminal agent keeps taking wakes instead of
/// completing. This is the single source of the `long_running` fact — both the
/// completion projection (fact gathering in `execution::advancement::recompute`)
/// and coordinator prompt-mode resolution call it, so the rule lives in exactly
/// one place. Non-agent nodes never qualify.
pub fn is_long_running_node(
    snapshot: &ExecutionSnapshot,
    node_id: &str,
    requires_output: bool,
) -> bool {
    // Only an agent node with no output contract can stand idle; trigger,
    // artifact, and action/pr nodes always complete to advance the DAG.
    let Some(node) = snapshot.recipe.nodes.iter().find(|n| n.id == node_id) else {
        return false;
    };
    if node.agent_config.is_none() || requires_output {
        return false;
    }
    // (b) A control-terminal has no outgoing control edge — nothing downstream
    // depends on it completing.
    let has_outgoing_control = snapshot.recipe.edges.iter().any(|edge| {
        edge.edge_type == crate::models::RecipeEdgeType::Control && edge.source_node_id == node_id
    });
    if has_outgoing_control || snapshot.contribution.is_some() {
        return false;
    }
    // (c) A recipe with any terminal action node (`pr` or `action`) is a shipping
    // recipe, not a standing one, so no node in it stands idle.
    !snapshot.recipe.nodes.iter().any(|n| {
        matches!(
            n.node_type,
            crate::models::RecipeNodeType::Pr | crate::models::RecipeNodeType::Action
        )
    })
}

/// Load the execution snapshot and derive whether `node_id` is long-running (see
/// [`is_long_running_node`]). The prompt assembler uses this to decide whether a
/// node gets the standing-node framing; the fact itself is derived in exactly one
/// place.
pub async fn is_long_running_node_conn(
    conn: &cairn_db::storage::TrackedConnection,
    node_id: &str,
    execution_id: &str,
    requires_output: bool,
) -> DbResult<bool> {
    let snapshot = require_execution_snapshot_conn(conn, execution_id).await?;
    Ok(is_long_running_node(&snapshot, node_id, requires_output))
}

/// Derive whether a node's work is destined for a pull request — whether the
/// context it produces flows into a `pr` node — from the execution's recipe
/// topology, not from any node flag or agent name. The walk follows the node's
/// `context-out` edges: a `pr` target answers yes, an `artifact` target carries
/// its producer's output onward so the walk continues through it, and every
/// other target (notably another agent, which consumes the context rather than
/// carrying it) ends that branch of the walk.
///
/// This is what separates a node whose branch will actually ship — the builder
/// of `build`/`chore`, the executor of `task-list`, the setup agent of
/// `setup`, a coordinator running on its own integration branch — from
/// every node that merely reads or reviews that work: a planner (whose
/// `context-out` terminates in a plan artifact consumed by the builder), a
/// review node (which has no `context-out` at all), and a delegated sub-agent
/// task (materialized with an inbound context edge and no outbound one). A job
/// with no recipe node of its own has no topology and therefore no PR.
///
/// The turn-end (`when:review`) check cadence is scoped on exactly this fact:
/// the heavy suites run for the tree a human will review, and nowhere else.
pub fn node_ships_a_pr(snapshot: &ExecutionSnapshot, node_id: &str) -> bool {
    let node_map: HashMap<&str, &RecipeNode> = snapshot
        .recipe
        .nodes
        .iter()
        .map(|node| (node.id.as_str(), node))
        .collect();
    let mut frontier: Vec<&str> = vec![node_id];
    let mut walked: std::collections::HashSet<&str> = std::collections::HashSet::new();
    walked.insert(node_id);
    while let Some(current) = frontier.pop() {
        for edge in snapshot.recipe.edges.iter().filter(|edge| {
            edge.edge_type == crate::models::RecipeEdgeType::Context
                && edge.source_node_id == current
                && edge.source_handle == crate::models::CONTEXT_OUT_HANDLE
        }) {
            let Some(target) = node_map.get(edge.target_node_id.as_str()) else {
                continue;
            };
            if target.node_type == crate::models::RecipeNodeType::Pr {
                return true;
            }
            // An artifact node carries its producer's output onward rather than
            // consuming it, so the walk continues through it. Every other node
            // type ends this branch of the walk.
            if target.node_type == crate::models::RecipeNodeType::Artifact
                && walked.insert(target.id.as_str())
            {
                frontier.push(target.id.as_str());
            }
        }
    }
    false
}

/// Load the execution snapshot and derive whether `node_id` ships a PR (see
/// [`node_ships_a_pr`]).
pub async fn node_ships_a_pr_conn(
    conn: &cairn_db::storage::TrackedConnection,
    node_id: &str,
    execution_id: &str,
) -> DbResult<bool> {
    let snapshot = require_execution_snapshot_conn(conn, execution_id).await?;
    Ok(node_ships_a_pr(&snapshot, node_id))
}

/// Whether `node_id` is a delivery producer: an agent whose PR opens from its
/// published artifact through a `publish` control edge
/// ([`crate::models::PUBLISH_HANDLE`]) rather than from its job completing.
/// Writing that artifact opens or updates the PR mid-session; the job rests
/// Idle between turns and completes only when its issue resolves.
///
/// Read from the snapshot's typed wiring, never from an artifact name, so an
/// execution keeps the lifecycle its snapshot pinned: an older snapshot's
/// builder wired by `control-out` still completes on handoff, and a transform
/// that prunes the PR (the `base` branch target, an upstream contribution)
/// removes the edge and the lifecycle with it.
pub fn is_delivery_node(snapshot: &ExecutionSnapshot, node_id: &str) -> bool {
    snapshot.recipe.edges.iter().any(|edge| {
        edge.edge_type == crate::models::RecipeEdgeType::Control
            && edge.source_node_id == node_id
            && edge.source_handle == crate::models::PUBLISH_HANDLE
    })
}

/// Load the execution snapshot and derive whether `node_id` is a delivery
/// producer (see [`is_delivery_node`]).
pub async fn is_delivery_node_conn(
    conn: &cairn_db::storage::TrackedConnection,
    node_id: &str,
    execution_id: &str,
) -> DbResult<bool> {
    let snapshot = require_execution_snapshot_conn(conn, execution_id).await?;
    Ok(is_delivery_node(&snapshot, node_id))
}

/// Assemble the system-prompt instruction text a running node inherits from its
/// upstream Instruction nodes. Loads the execution snapshot and delegates to
/// [`instruction_prompt_from_snapshot`] for the selection and ordering rules.
/// Returns an empty string when the node has no upstream Instruction node, so
/// injection is purely additive.
pub async fn resolve_instruction_prompt_conn(
    conn: &cairn_db::storage::TrackedConnection,
    node_id: &str,
    execution_id: &str,
) -> DbResult<String> {
    let snapshot = require_execution_snapshot_conn(conn, execution_id).await?;
    Ok(instruction_prompt_from_snapshot(&snapshot, node_id))
}

/// Join the content of every Instruction node whose `context-out` feeds
/// `node_id` via a context edge, in a deterministic top-to-bottom layout order
/// (source `position.y`, then `position.x`, then edge index) so a recipe
/// author's arrangement composes predictably. Multiple Instruction nodes join
/// with a blank line. Only `Instruction` sources contribute — a `Context` node,
/// whose content is a work packet delivered to the initial user message rather
/// than framing, is deliberately ignored — so the result is empty for any
/// recipe with no Instruction node.
fn instruction_prompt_from_snapshot(snapshot: &ExecutionSnapshot, node_id: &str) -> String {
    let mut matched: Vec<(f32, f32, usize, &str)> = Vec::new();
    for (idx, edge) in snapshot.recipe.edges.iter().enumerate() {
        if edge.edge_type != crate::models::RecipeEdgeType::Context
            || edge.target_node_id != node_id
        {
            continue;
        }
        let Some(source) = snapshot
            .recipe
            .nodes
            .iter()
            .find(|n| n.id == edge.source_node_id)
        else {
            continue;
        };
        if source.node_type != crate::models::RecipeNodeType::Instruction {
            continue;
        }
        if let Some(content) = source.context_config.as_ref().map(|c| c.content.as_str()) {
            matched.push((source.position.y, source.position.x, idx, content));
        }
    }
    matched.sort_by(|a, b| {
        a.0.partial_cmp(&b.0)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal))
            .then(a.2.cmp(&b.2))
    });
    matched
        .iter()
        .map(|(_, _, _, content)| *content)
        .collect::<Vec<_>>()
        .join("\n\n")
}

async fn load_action_config_schema_conn(
    conn: &cairn_db::storage::TrackedConnection,
    action_config_id: &str,
) -> DbResult<Option<OutputSchemaInfo>> {
    let mut rows = conn
        .query(
            "SELECT input_schema, tool_name, tool_description
             FROM action_configs WHERE id = ?1",
            (action_config_id,),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let Some(schema_str) = row.opt_text(0)? else {
        return Ok(None);
    };
    let Ok(schema_json) = serde_json::from_str::<serde_json::Value>(&schema_str) else {
        return Ok(None);
    };
    Ok(Some(OutputSchemaInfo {
        schema: OutputSchema::Custom(schema_json),
        artifact_name: None,
        confirm_policy: crate::models::ConfirmPolicy::default(),
        tool_name: row.opt_text(1)?,
        description: row.opt_text(2)?,
    }))
}

fn extract_schema_from_slot_config(
    schema_config: &crate::models::SchemaConfig,
) -> DbResult<Option<OutputSchemaInfo>> {
    let tool_name = schema_config.tool_name.clone();
    let description = schema_config.description.clone();
    let confirm_policy = schema_config.confirm_policy;
    let artifact_name = Some(schema_config.name.clone()).filter(|n| !n.is_empty());

    // The shape is the node's own self-contained inline JSON Schema. `None` means
    // it inherits the shape from a downstream context-edge target.
    if let Some(schema_json) = &schema_config.schema {
        return Ok(Some(OutputSchemaInfo {
            schema: OutputSchema::Custom(schema_json.clone()),
            artifact_name,
            confirm_policy,
            tool_name,
            description,
        }));
    }

    Ok(None)
}

#[cfg(test)]
mod port_model_tests {
    use super::*;
    use crate::models::{
        ActionNodeConfig, AgentNodeConfig, ArtifactNodeConfig, ConfirmPolicy, ContextNodeConfig,
        NodePosition, RecipeEdge, RecipeEdgeType, RecipeNode, RecipeNodeType, RecipeSnapshot,
        RecipeTrigger, SchemaConfig, TriggerContext, TriggerType,
    };

    use std::collections::HashMap;

    fn agent(id: &str) -> RecipeNode {
        RecipeNode {
            id: id.to_string(),
            node_type: RecipeNodeType::Agent,
            name: id.to_string(),
            position: NodePosition { x: 0.0, y: 0.0 },
            parent_id: None,
            trigger_config: None,
            agent_config: Some(AgentNodeConfig {
                rounds: None,
                agent_config_id: Some(id.to_string()),
                models: None,
                constraints: Default::default(),
                output_schema: None,
                git_config: None,
            }),
            action_config: None,
            checkpoint_config: None,
            artifact_config: None,
            condition_config: None,
            decision_config: None,
            context_config: None,
        }
    }

    fn artifact_node(id: &str, name: &str, policy: ConfirmPolicy) -> RecipeNode {
        RecipeNode {
            id: id.to_string(),
            node_type: RecipeNodeType::Artifact,
            name: id.to_string(),
            position: NodePosition { x: 0.0, y: 0.0 },
            parent_id: None,
            trigger_config: None,
            agent_config: None,
            action_config: None,
            checkpoint_config: None,
            artifact_config: Some(ArtifactNodeConfig {
                name: name.to_string(),
                schema: Some(serde_json::json!({
                    "type": "object",
                    "required": ["title", "content"],
                    "properties": {
                        "title": { "type": "string" },
                        "content": { "type": "string" }
                    }
                })),
                confirm_policy: policy,
                content: None,
            }),
            condition_config: None,
            decision_config: None,
            context_config: None,
        }
    }

    fn pr_node(id: &str, name: &str) -> RecipeNode {
        RecipeNode {
            id: id.to_string(),
            node_type: RecipeNodeType::Pr,
            name: id.to_string(),
            position: NodePosition { x: 0.0, y: 0.0 },
            parent_id: None,
            trigger_config: None,
            agent_config: None,
            action_config: Some(ActionNodeConfig {
                action_config_id: None,
                action: String::new(),
                action_params: serde_json::Value::Null,
                input_schema: Some(SchemaConfig {
                    name: name.to_string(),
                    schema: Some(serde_json::json!({"type": "object"})),
                    // A `user` policy here must be overridden to `auto` by the
                    // resolver: the PR lifecycle is the gate (CAIRN-1219).
                    confirm_policy: ConfirmPolicy::User,
                    tool_name: None,
                    description: None,
                }),
                output_schema: None,
            }),
            checkpoint_config: None,
            artifact_config: None,
            condition_config: None,
            decision_config: None,
            context_config: None,
        }
    }

    fn ctx_edge(id: &str, from: &str, from_handle: &str, to: &str, to_handle: &str) -> RecipeEdge {
        RecipeEdge {
            id: id.to_string(),
            edge_type: RecipeEdgeType::Context,
            source_node_id: from.to_string(),
            source_handle: from_handle.to_string(),
            target_node_id: to.to_string(),
            target_handle: to_handle.to_string(),
        }
    }

    fn snapshot(nodes: Vec<RecipeNode>, edges: Vec<RecipeEdge>) -> ExecutionSnapshot {
        ExecutionSnapshot {
            continuity: Default::default(),
            branch_target: Default::default(),
            contribution: None,
            cut: None,
            adopted_branch: None,
            recipe: RecipeSnapshot {
                id: "recipe-1".to_string(),
                name: "Recipe".to_string(),
                description: None,
                trigger: RecipeTrigger::Manual,
                nodes,
                edges,
            },
            agents: HashMap::new(),
            skills: HashMap::new(),
            trigger_context: TriggerContext {
                issue_id: Some("i-1".to_string()),
                project_id: "p-1".to_string(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
            inline_delegated_packets: vec![],
            created_at: 1,
        }
    }

    fn instruction_node(id: &str, content: &str, x: f32, y: f32) -> RecipeNode {
        RecipeNode {
            id: id.to_string(),
            node_type: RecipeNodeType::Instruction,
            name: id.to_string(),
            position: NodePosition { x, y },
            parent_id: None,
            trigger_config: None,
            agent_config: None,
            action_config: None,
            checkpoint_config: None,
            artifact_config: None,
            condition_config: None,
            decision_config: None,
            context_config: Some(ContextNodeConfig {
                content: content.to_string(),
            }),
        }
    }

    #[test]
    fn instruction_prompt_composes_in_layout_order() {
        // Two Instruction nodes both feed the agent; they compose top-to-bottom
        // by source (y, x), joined with a blank line — independent of edge order.
        let snap = snapshot(
            vec![
                agent("coordinator"),
                instruction_node("lower", "second", 0.0, 100.0),
                instruction_node("upper", "first", 0.0, 10.0),
            ],
            vec![
                ctx_edge("e1", "lower", "context-out", "coordinator", "context-in"),
                ctx_edge("e2", "upper", "context-out", "coordinator", "context-in"),
            ],
        );
        assert_eq!(
            instruction_prompt_from_snapshot(&snap, "coordinator"),
            "first\n\nsecond"
        );
    }

    #[test]
    fn instruction_prompt_empty_without_instruction_edge() {
        // A recipe with no Instruction node yields the bare role prompt: a
        // Context node feeding the agent is deliberately NOT treated as framing.
        let snap = snapshot(
            vec![
                agent("coordinator"),
                artifact_node("a", "plan", ConfirmPolicy::Auto),
            ],
            vec![ctx_edge(
                "e1",
                "a",
                "context-out",
                "coordinator",
                "context-in",
            )],
        );
        assert_eq!(instruction_prompt_from_snapshot(&snap, "coordinator"), "");
    }

    async fn test_db() -> LocalDb {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("inputs.db"))
            .await
            .unwrap();
        // Leak the tempdir so the file outlives the test body.
        std::mem::forget(temp);
        db
    }

    #[tokio::test]
    async fn transcript_fallback_reads_only_latest_assistant_text_for_the_job() {
        let db = crate::storage::migrated_test_db("workflow-transcript-input.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id,project_id,status,created_at,updated_at) VALUES('j','p','complete',1,1),('other','p','complete',1,1);
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('r','j','exited',1,1),('other-run','other','exited',1,1);
             INSERT INTO events(id,run_id,sequence,timestamp,event_type,data,created_at) VALUES
                ('old','r',1,1,'assistant','{\"content\":\"old\"}',1),
                ('answer','r',2,2,'assistant','{\"content\":\"answer\",\"providerExtension\":{\"newField\":true}}',2),
                ('tool','r',3,3,'tool','{\"content\":\"tool output\"}',3),
                ('unrelated','other-run',99,4,'assistant','{\"content\":\"unrelated\"}',4);",
        ).await.unwrap();
        let read = || db.read(|conn| Box::pin(load_last_assistant_message_conn(conn, "j")));
        assert_eq!(read().await.unwrap().as_deref(), Some("answer"));
        // A newer non-text assistant event has no fallback text. Do not invent
        // text by serializing structured content or silently use an older turn.
        db.execute(
            "UPDATE events SET data = ?1 WHERE id = 'answer'",
            (r#"{"content":[{"text":"structured"}]}"#,),
        )
        .await
        .unwrap();
        assert_eq!(read().await.unwrap(), None);
    }

    /// planner --context-out--> plan(ArtifactNode) --context-out--> builder,
    /// builder --context-out--> pr. Plus an optional ctx-self `notes` node.
    fn planned_snapshot(with_ctx_self: bool) -> ExecutionSnapshot {
        let mut nodes = vec![
            agent("planner"),
            artifact_node("plan-node", "plan", ConfirmPolicy::User),
            agent("builder"),
            pr_node("pr", "create-pr"),
        ];
        let mut edges = vec![
            ctx_edge("e1", "planner", "context-out", "plan-node", "context-in"),
            ctx_edge("e2", "plan-node", "context-out", "builder", "context-in"),
            ctx_edge("e3", "builder", "context-out", "pr", "context-in"),
        ];
        if with_ctx_self {
            nodes.push(artifact_node("notes-node", "notes", ConfirmPolicy::Auto));
            edges.push(ctx_edge(
                "e4",
                "planner",
                "context-self",
                "notes-node",
                "context-in",
            ));
        }
        snapshot(nodes, edges)
    }

    #[tokio::test]
    async fn terminal_contract_follows_context_out_to_artifact_node() {
        let db = test_db().await;
        let snap = planned_snapshot(false);
        let info = db
            .read(move |conn| {
                let snap = snap.clone();
                Box::pin(async move {
                    find_downstream_artifact_schema_with_snapshot_conn(conn, &snap, "planner").await
                })
            })
            .await
            .unwrap()
            .expect("planner has a terminal contract");
        assert_eq!(info.artifact_name.as_deref(), Some("plan"));
        assert_eq!(info.confirm_policy, ConfirmPolicy::User);
        assert!(matches!(info.schema, OutputSchema::Custom(_)));

        let build = cairn_domain::RecipeFile::from_yaml(include_str!(
            "../../../packs/core/recipes/build.yaml"
        ))
        .unwrap()
        .into_recipe(None, None);
        let reviewer_id = build
            .nodes
            .iter()
            .find(|node| {
                node.agent_config
                    .as_ref()
                    .and_then(|cfg| cfg.agent_config_id.as_deref())
                    == Some("pr-review")
            })
            .expect("build reviewer")
            .id
            .clone();
        let snap = snapshot(build.nodes, build.edges);
        let verdict = db
            .read(move |conn| {
                let snap = snap.clone();
                let reviewer_id = reviewer_id.clone();
                Box::pin(async move {
                    find_downstream_artifact_schema_with_snapshot_conn(conn, &snap, &reviewer_id)
                        .await
                })
            })
            .await
            .unwrap()
            .expect("build reviewer has a terminal contract");
        assert_eq!(verdict.artifact_name.as_deref(), Some("verdict"));
        assert_eq!(verdict.confirm_policy, ConfirmPolicy::Auto);
        assert!(matches!(&verdict.schema, OutputSchema::Preset(name) if name == "review-verdict"));
        let schema = crate::output_schemas::resolve_output_schema(None, &verdict.schema).unwrap();
        assert!(!crate::output_schemas::is_preset_schema("review-verdict"));
        assert_eq!(schema["required"], serde_json::json!(["verdict"]));
        assert_eq!(schema["additionalProperties"], false);
    }

    #[tokio::test]
    async fn pr_target_forces_auto_confirm() {
        let db = test_db().await;
        let snap = planned_snapshot(false);
        let info = db
            .read(move |conn| {
                let snap = snap.clone();
                Box::pin(async move {
                    find_downstream_artifact_schema_with_snapshot_conn(conn, &snap, "builder").await
                })
            })
            .await
            .unwrap()
            .expect("builder feeds the pr");
        assert_eq!(info.artifact_name.as_deref(), Some("create-pr"));
        // The pr input schema declared `user`, but the PR lifecycle is the gate.
        assert_eq!(info.confirm_policy, ConfirmPolicy::Auto);
    }

    #[tokio::test]
    async fn direct_agent_context_out_fanout_does_not_hide_terminal_contract() {
        let db = test_db().await;
        let snap = snapshot(
            vec![
                agent("builder"),
                agent("reviewer"),
                pr_node("pr", "create-pr"),
            ],
            vec![
                ctx_edge("e1", "builder", "context-out", "reviewer", "context-in"),
                ctx_edge("e2", "builder", "context-out", "pr", "context-in"),
            ],
        );
        let info = db
            .read(move |conn| {
                let snap = snap.clone();
                Box::pin(async move {
                    find_downstream_artifact_schema_with_snapshot_conn(conn, &snap, "builder").await
                })
            })
            .await
            .unwrap()
            .expect("builder terminal contract survives fanout");
        assert_eq!(info.artifact_name.as_deref(), Some("create-pr"));
    }

    #[tokio::test]
    async fn ctx_self_target_is_not_the_terminal_contract() {
        let snap = planned_snapshot(true);
        // ctx-self enumeration finds `notes`...
        let selfs = resolve_ctx_self_schemas_with_snapshot(&snap, "planner");
        assert_eq!(selfs.len(), 1);
        assert_eq!(selfs[0].artifact_name.as_deref(), Some("notes"));

        // ...but the terminal contract is still `plan`, never `notes`.
        let db = test_db().await;
        let info = db
            .read(move |conn| {
                let snap = snap.clone();
                Box::pin(async move {
                    find_downstream_artifact_schema_with_snapshot_conn(conn, &snap, "planner").await
                })
            })
            .await
            .unwrap()
            .expect("terminal contract");
        assert_eq!(info.artifact_name.as_deref(), Some("plan"));
    }

    #[tokio::test]
    async fn legacy_inline_output_schema_still_resolves() {
        // Old snapshot: planner carries an inline outputSchema and a direct
        // context-out edge to the builder (no ArtifactNode).
        let mut planner = agent("planner");
        planner.agent_config = Some(AgentNodeConfig {
            rounds: None,
            agent_config_id: Some("planner".to_string()),
            models: None,
            constraints: Default::default(),
            output_schema: Some(SchemaConfig {
                name: "plan".to_string(),
                schema: Some(serde_json::json!({"type": "object"})),
                confirm_policy: ConfirmPolicy::User,
                tool_name: None,
                description: None,
            }),
            git_config: None,
        });
        let snap = snapshot(
            vec![planner, agent("builder")],
            vec![ctx_edge(
                "e1",
                "planner",
                "context-out",
                "builder",
                "context-in",
            )],
        );
        let db = test_db().await;
        let info = db
            .read(move |conn| {
                let snap = snap.clone();
                Box::pin(async move {
                    find_downstream_artifact_schema_with_snapshot_conn(conn, &snap, "planner").await
                })
            })
            .await
            .unwrap()
            .expect("legacy inline schema resolves");
        assert_eq!(info.artifact_name.as_deref(), Some("plan"));
        assert_eq!(info.confirm_policy, ConfirmPolicy::User);
    }

    #[tokio::test]
    async fn consumer_reads_producer_artifact_through_artifact_node() {
        let db = test_db().await;
        let snap = planned_snapshot(false);
        let snapshot_json = snap.to_json().unwrap();
        db.write(move |conn| {
            let snapshot_json = snapshot_json.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-1','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-1','w-1','P','p','/tmp/p',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-1','p-1',1,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-1','recipe-1','i-1','p-1','running',1,1,?1)", (snapshot_json.as_str(),)).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-planner','e-1','planner','i-1','p-1','complete','planner','planner',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-builder','e-1','builder','i-1','p-1','running','builder','builder',1,1)", ()).await?;
                conn.execute("INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at) VALUES ('a-plan','j-planner','plan',1,'{\"title\":\"Plan A\",\"content\":\"do the thing\"}',1,'plan',1,1)", ()).await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();

        let inputs = db
            .read(|conn| {
                Box::pin(async move {
                    let builder = crate::db_records::load_live_job_by_execution_node_conn(
                        conn, "e-1", "builder",
                    )
                    .await?
                    .expect("builder job");
                    resolve_job_inputs_conn(conn, &builder).await
                })
            })
            .await
            .unwrap();

        let plan_input = inputs
            .iter()
            .find(|i| i.artifact_type == "plan")
            .expect("builder receives the planner's plan artifact");
        assert_eq!(
            plan_input.data.get("content").and_then(|v| v.as_str()),
            Some("do the thing")
        );
        // The input names exactly which stored version it embeds, so a later
        // revision can be delivered against it.
        assert_eq!(
            plan_input.source,
            Some(ArtifactInputSource {
                producer_job_id: "j-planner".to_string(),
                output_name: "plan".to_string(),
                version: 1,
                uri: "cairn://p/p/1/1/planner/plan".to_string(),
                delivery: InputDelivery::Content,
            })
        );
    }

    /// A context edge landing on an agent's `context-ref` port resolves to the
    /// artifact's identity and current version; the build review node is
    /// wired this way so it reads the plan of record rather than a snapshot.
    #[tokio::test]
    async fn a_context_ref_edge_resolves_to_a_reference_at_the_latest_version() {
        let db = test_db().await;
        let mut snap = planned_snapshot(false);
        snap.recipe.nodes.push(agent("reviewer"));
        snap.recipe.edges.push(ctx_edge(
            "e9",
            "plan-node",
            "context-out",
            "reviewer",
            crate::models::CONTEXT_REF_HANDLE,
        ));
        let snapshot_json = snap.to_json().unwrap();
        db.write(move |conn| {
            let snapshot_json = snapshot_json.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-1','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-1','w-1','P','p','/tmp/p',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-1','p-1',1,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-1','recipe-1','i-1','p-1','running',1,1,?1)", (snapshot_json.as_str(),)).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-planner','e-1','planner','i-1','p-1','complete','planner','planner',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-reviewer','e-1','reviewer','i-1','p-1','running','reviewer','reviewer',1,1)", ()).await?;
                conn.execute("INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at) VALUES ('a-plan-1','j-planner','plan',1,'{\"title\":\"Plan A\",\"content\":\"old\"}',1,'plan',1,1)", ()).await?;
                conn.execute("INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at) VALUES ('a-plan-3','j-planner','plan',1,'{\"title\":\"Plan A\",\"content\":\"LATEST PLAN BODY\"}',3,'plan',2,2)", ()).await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();

        let inputs = db
            .read(|conn| {
                Box::pin(async move {
                    let reviewer = crate::db_records::load_live_job_by_execution_node_conn(
                        conn, "e-1", "reviewer",
                    )
                    .await?
                    .expect("reviewer job");
                    resolve_job_inputs_conn(conn, &reviewer).await
                })
            })
            .await
            .unwrap();

        assert_eq!(inputs.len(), 1, "{inputs:?}");
        let source = inputs[0].source.as_ref().expect("a referenced artifact");
        assert_eq!(source.delivery, InputDelivery::Reference);
        assert_eq!(source.version, 3);
        assert_eq!(source.uri, "cairn://p/p/1/1/planner/plan");
        let rendered = crate::advancement::format_resolved_inputs(&inputs);
        assert!(
            rendered.contains("`cairn://p/p/1/1/planner/plan` (version 3"),
            "{rendered}"
        );
        assert!(
            !rendered.contains("LATEST PLAN BODY"),
            "no plan text: {rendered}"
        );
    }

    /// Seed project, issue and an execution of `snap` with a complete
    /// `producer` job and a running `consumer` job, then insert `artifacts`
    /// rows `(id, output_name, version)` on the producer.
    async fn seed_producer_consumer(
        snap: &ExecutionSnapshot,
        producer: &'static str,
        consumer: &'static str,
        artifacts: &'static [(&'static str, &'static str, i64)],
    ) -> LocalDb {
        let db = test_db().await;
        let snapshot_json = snap.to_json().unwrap();
        db.write(move |conn| {
            let snapshot_json = snapshot_json.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-1','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-1','w-1','P','p','/tmp/p',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-1','p-1',1,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-1','recipe-1','i-1','p-1','running',1,1,?1)", (snapshot_json.as_str(),)).await?;
                for (node, status) in [(producer, "complete"), (consumer, "running")] {
                    conn.execute(
                        "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES (?1,'e-1',?2,'i-1','p-1',?3,?2,?2,1,1)",
                        params![format!("j-{node}"), node, status],
                    )
                    .await?;
                }
                for (id, name, version) in artifacts {
                    conn.execute(
                        "INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at) VALUES (?1,?2,?3,1,?4,?5,?3,?5,?5)",
                        params![*id, format!("j-{producer}"), *name, format!("{{\"title\":\"{id}\"}}"), *version],
                    )
                    .await?;
                }
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();
        db
    }

    async fn consumer_inputs(db: &LocalDb, consumer: &'static str) -> Vec<ResolvedInput> {
        db.read(move |conn| {
            Box::pin(async move {
                let job =
                    crate::db_records::load_live_job_by_execution_node_conn(conn, "e-1", consumer)
                        .await?
                        .expect("consumer job");
                resolve_job_inputs_conn(conn, &job).await
            })
        })
        .await
        .unwrap()
    }

    /// A Lead owns its plan as a `context-self` living doc and ships the PR
    /// itself: `lead@context-self -> plan-node -> reviewer@context-ref`,
    /// `lead@context-out -> pr`.
    fn lead_snapshot() -> ExecutionSnapshot {
        snapshot(
            vec![
                agent("lead"),
                artifact_node("plan-node", "plan", ConfirmPolicy::User),
                pr_node("pr", "create-pr"),
                agent("reviewer"),
            ],
            vec![
                ctx_edge("e1", "lead", "context-self", "plan-node", "context-in"),
                ctx_edge("e2", "lead", "context-out", "pr", "context-in"),
                ctx_edge(
                    "e3",
                    "plan-node",
                    "context-out",
                    "reviewer",
                    crate::models::CONTEXT_REF_HANDLE,
                ),
            ],
        )
    }

    /// The reviewer of a Lead reads the Lead's `context-self` plan by
    /// reference at its latest version, not the PR the Lead also wrote.
    #[tokio::test]
    async fn a_context_self_plan_resolves_to_its_context_ref_reviewer() {
        let db = seed_producer_consumer(
            &lead_snapshot(),
            "lead",
            "reviewer",
            &[
                ("a-plan-1", "plan", 1),
                ("a-pr", "create-pr", 1),
                ("a-plan-2", "plan", 2),
            ],
        )
        .await;
        let inputs = consumer_inputs(&db, "reviewer").await;
        assert_eq!(inputs.len(), 1, "{inputs:?}");
        assert_eq!(
            inputs[0].source,
            Some(ArtifactInputSource {
                producer_job_id: "j-lead".to_string(),
                output_name: "plan".to_string(),
                version: 2,
                uri: "cairn://p/p/1/1/lead/plan".to_string(),
                delivery: InputDelivery::Reference,
            })
        );
    }

    /// A pending (unconfirmed) plan revision is never the reviewer's plan: it
    /// keeps resolving the confirmed version until the gate owner confirms.
    #[tokio::test]
    async fn a_pending_context_self_revision_resolves_to_the_confirmed_version() {
        let db = seed_producer_consumer(
            &lead_snapshot(),
            "lead",
            "reviewer",
            &[("a-plan-1", "plan", 1), ("a-plan-2", "plan", 2)],
        )
        .await;
        db.execute(
            "UPDATE artifacts SET confirmed = 0 WHERE id = 'a-plan-2'",
            (),
        )
        .await
        .unwrap();
        let held = |inputs: Vec<ResolvedInput>| inputs[0].source.as_ref().unwrap().version;
        assert_eq!(held(consumer_inputs(&db, "reviewer").await), 1);
        db.execute(
            "UPDATE artifacts SET confirmed = 1 WHERE id = 'a-plan-2'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(held(consumer_inputs(&db, "reviewer").await), 2);
    }

    /// A plan the Lead has not written resolves to nothing: the reviewer is
    /// never handed the Lead's `create-pr` in its place.
    #[tokio::test]
    async fn a_missing_context_self_plan_never_falls_back_to_another_artifact() {
        let db = seed_producer_consumer(
            &lead_snapshot(),
            "lead",
            "reviewer",
            &[("a-pr", "create-pr", 3)],
        )
        .await;
        let inputs = consumer_inputs(&db, "reviewer").await;
        assert!(inputs.is_empty(), "{inputs:?}");
    }

    /// A `context-out` ArtifactNode keeps its latest-artifact fallback, and that
    /// fallback still skips the producer's `context-self` docs (CAIRN-1953).
    #[tokio::test]
    async fn a_context_out_artifact_node_still_excludes_context_self_docs() {
        let db = seed_producer_consumer(
            &planned_snapshot(true),
            "planner",
            "builder",
            &[("a-notes", "notes", 4)],
        )
        .await;
        let inputs = consumer_inputs(&db, "builder").await;
        assert!(inputs.is_empty(), "{inputs:?}");
    }

    /// The latest-across-job fallback must skip a higher-versioned context-self
    /// living doc and return the real terminal artifact (CAIRN-1953).
    #[tokio::test]
    async fn load_artifact_for_edge_excludes_ctx_self_from_fallback() {
        let db = test_db().await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-1','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-1','w-1','P','p','/tmp/p',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-1','p-1',1,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-1','recipe-1','i-1','p-1','running',1,1,'{}')", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-coord','e-1','coord','i-1','p-1','complete','coord','coord',1,1)", ()).await?;
                conn.execute("INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at) VALUES ('a-pr','j-coord','create-pr',1,'{\"title\":\"Real PR\"}',1,'create-pr',1,1)", ()).await?;
                conn.execute("INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at) VALUES ('a-plan','j-coord','plan',1,'{\"title\":\"Plan doc\"}',2,'plan',1,1)", ()).await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();

        let (by_name, by_handle_excluded, by_handle_unfiltered) = db
            .read(|conn| {
                Box::pin(async move {
                    let exclude = vec!["plan".to_string()];
                    let by_name =
                        load_artifact_for_edge_conn(conn, "j-coord", "create-pr", &exclude).await?;
                    let by_handle_excluded =
                        load_artifact_for_edge_conn(conn, "j-coord", "context-out", &exclude)
                            .await?;
                    let by_handle_unfiltered =
                        load_artifact_for_edge_conn(conn, "j-coord", "context-out", &[]).await?;
                    Ok::<_, DbError>((by_name, by_handle_excluded, by_handle_unfiltered))
                })
            })
            .await
            .unwrap();

        // Exact match by contract name returns create-pr.
        assert_eq!(by_name.unwrap().artifact_type, "create-pr");
        // Handle keying misses; the fallback skips the higher-versioned ctx-self
        // `plan` and returns create-pr.
        assert_eq!(by_handle_excluded.unwrap().artifact_type, "create-pr");
        // Without the exclusion, the latest-across-job fallback returns `plan`
        // — the exact pre-fix behavior that opened the PR with the wrong content.
        assert_eq!(by_handle_unfiltered.unwrap().artifact_type, "plan");
    }

    /// A delegated sub-agent task is materialized into the DAG as a trigger +
    /// context + agent triple wired INBOUND only (see
    /// `effects::dag::delegation::expand_delegated_packets`): its context-in
    /// carries the work packet and it has no context-out at all. Nothing it
    /// commits is destined for a PR of its own, which is why its turn end runs
    /// no review cadence (CAIRN-3334).
    #[test]
    fn a_delegated_sub_agent_node_ships_nothing() {
        let mut context_node = artifact_node("delegated-1-context", "packet", ConfirmPolicy::Auto);
        context_node.node_type = RecipeNodeType::Context;
        let snap = snapshot(
            vec![
                agent("builder"),
                pr_node("pr", "create-pr"),
                context_node,
                agent("delegated-1-agent"),
            ],
            vec![
                ctx_edge("e1", "builder", "context-out", "pr", "context-in"),
                ctx_edge(
                    "e2",
                    "delegated-1-context",
                    "context-out",
                    "delegated-1-agent",
                    "context-in",
                ),
            ],
        );
        assert!(node_ships_a_pr(&snap, "builder"));
        assert!(!node_ships_a_pr(&snap, "delegated-1-agent"));
        // A job with no recipe node of its own has no topology and no PR.
        assert!(!node_ships_a_pr(&snap, "no-such-node"));
    }

    /// The builder feeds the PR node AND fans its context out to a review agent
    /// (the shape of the shipped `build` recipe). The fanout must not hide the
    /// PR, and the reviewer — which consumes context rather than carrying it —
    /// must not inherit the builder's answer.
    #[test]
    fn context_fanout_to_an_agent_neither_hides_nor_spreads_the_pr() {
        let snap = snapshot(
            vec![
                agent("builder"),
                agent("reviewer"),
                pr_node("pr", "create-pr"),
            ],
            vec![
                ctx_edge("e1", "builder", "context-out", "reviewer", "context-in"),
                ctx_edge("e2", "builder", "context-out", "pr", "context-in"),
            ],
        );
        assert!(node_ships_a_pr(&snap, "builder"));
    }

    /// An artifact node carries its producer's output onward rather than
    /// consuming it, so a PR reached through one still counts — while a plan
    /// artifact consumed by a downstream BUILDER does not make its planner a
    /// shipper.
    #[test]
    fn an_artifact_carries_the_walk_onward_but_an_agent_ends_it() {
        let carried = snapshot(
            vec![
                agent("builder"),
                artifact_node("draft", "draft", ConfirmPolicy::Auto),
                pr_node("pr", "create-pr"),
            ],
            vec![
                ctx_edge("e1", "builder", "context-out", "draft", "context-in"),
                ctx_edge("e2", "draft", "context-out", "pr", "context-in"),
            ],
        );
        assert!(node_ships_a_pr(&carried, "builder"));
    }

    /// A context-self living doc is the node's own scratch surface, never a
    /// hand-off. A coordinator's board must not be mistaken for a PR path, and
    /// a cycle through one must terminate.
    #[test]
    fn a_ctx_self_doc_is_not_a_pr_path() {
        let snap = snapshot(
            vec![
                agent("coordinator"),
                artifact_node("board", "board", ConfirmPolicy::Auto),
            ],
            vec![
                ctx_edge("e1", "coordinator", "context-self", "board", "context-in"),
                // A self-referential carrier: the walk must not loop forever.
                ctx_edge("e2", "board", "context-out", "board", "context-in"),
            ],
        );
        assert!(!node_ships_a_pr(&snap, "coordinator"));
    }

    const CHORE_YAML: &str = include_str!("../../../packs/core/recipes/chore.yaml");
    const BUILD_YAML: &str = include_str!("../../../packs/core/recipes/build.yaml");
    const TASK_LIST_YAML: &str = include_str!("../../../packs/core/recipes/task-list.yaml");
    const COORDINATOR_YAML: &str = include_str!("../../../packs/core/recipes/coordinator.yaml");
    const SETUP_YAML: &str = include_str!("../../../packs/core/recipes/setup.yaml");

    /// The bundled recipes, parsed the way an execution snapshot is built from
    /// them. `into_recipe` reassigns node ids, so agent nodes are keyed by their
    /// agent config id.
    fn bundled_snapshot(yaml: &str) -> ExecutionSnapshot {
        let recipe = crate::models::RecipeFile::from_yaml(yaml)
            .expect("bundled recipe parses")
            .into_recipe(Some("default".to_string()), None);
        snapshot(recipe.nodes.clone(), recipe.edges.clone())
    }

    fn agent_node_id(snap: &ExecutionSnapshot, agent_config_id: &str) -> String {
        snap.recipe
            .nodes
            .iter()
            .find(|node| {
                node.agent_config
                    .as_ref()
                    .and_then(|c| c.agent_config_id.as_deref())
                    == Some(agent_config_id)
            })
            .unwrap_or_else(|| panic!("recipe has an agent node for '{agent_config_id}'"))
            .id
            .clone()
    }

    /// Read against the recipes Cairn actually ships: in each one exactly the
    /// agent whose branch becomes the pull request qualifies, and every agent
    /// that only reads, plans, or reviews that work does not. This is the rule
    /// the turn-end review cadence is scoped on (CAIRN-3334). Every bundled PR
    /// recipe also publishes: the shipping agent, and no bystander, is a
    /// delivery node, so its job is submission-gated.
    #[test]
    fn bundled_recipes_qualify_only_the_agent_whose_branch_ships() {
        let cases: [(&str, &str, &[&str]); 5] = [
            (CHORE_YAML, "build", &[]),
            (BUILD_YAML, "build", &["planner", "pr-review"]),
            (TASK_LIST_YAML, "executor", &["task-planner"]),
            (COORDINATOR_YAML, "coordinator", &[]),
            (SETUP_YAML, "cairn-setup", &[]),
        ];
        for (yaml, shipper, bystanders) in cases {
            let snap = bundled_snapshot(yaml);
            let name = &snap.recipe.name;
            assert!(
                node_ships_a_pr(&snap, &agent_node_id(&snap, shipper)),
                "{name}: '{shipper}' ships the PR"
            );
            assert!(
                is_delivery_node(&snap, &agent_node_id(&snap, shipper)),
                "{name}: '{shipper}' publishes its PR"
            );
            for bystander in bystanders {
                assert!(
                    !node_ships_a_pr(&snap, &agent_node_id(&snap, bystander)),
                    "{name}: '{bystander}' does not ship a PR"
                );
                assert!(
                    !is_delivery_node(&snap, &agent_node_id(&snap, bystander)),
                    "{name}: '{bystander}' is not a delivery node"
                );
            }
        }
    }

    /// A coordinator on the BASE branch is a standing node: it has no branch and
    /// no PR of its own, and `apply_branch_target` expresses that by pruning the
    /// recipe's PR nodes. The cadence scope needs no special case for it — the
    /// same topology walk simply finds nothing to ship to.
    #[test]
    fn a_standing_coordinator_ships_nothing() {
        let recipe = crate::models::RecipeFile::from_yaml(COORDINATOR_YAML)
            .expect("bundled recipe parses")
            .into_recipe(Some("default".to_string()), None);
        let declared = recipe.branch_targets.clone();
        let mut snap = snapshot(recipe.nodes.clone(), recipe.edges.clone());
        let coordinator = agent_node_id(&snap, "coordinator");
        assert!(node_ships_a_pr(&snap, &coordinator));
        assert!(is_delivery_node(&snap, &coordinator));

        crate::branch_target::apply_branch_target(
            &mut snap,
            Some(crate::models::BranchTarget::Base),
            &declared,
        )
        .expect("the coordinator recipe declares the base target");
        assert!(!node_ships_a_pr(&snap, &coordinator));
        assert!(
            !is_delivery_node(&snap, &coordinator),
            "a standing coordinator is not submission-gated"
        );
    }
}
