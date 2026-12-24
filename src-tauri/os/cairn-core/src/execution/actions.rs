use crate::action_runs::queries::action_run_from_row;
use crate::models::{
    interpolate_template, ActionConfig, ActionNodeConfig, ActionRun, Artifact, ExecutionSnapshot,
    RecipeEdge, RecipeNode,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, LocalDb, RowExt};
use cairn_db::turso::params;
use std::collections::HashMap;

fn parse_json_option(
    value: Option<String>,
    label: &str,
) -> Result<Option<serde_json::Value>, DbError> {
    value
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|error| DbError::Row(format!("invalid {label} JSON: {error}")))
}

pub async fn complete_action_run(
    orch: &Orchestrator,
    action_run_id: &str,
    node: &RecipeNode,
    result: Option<serde_json::Value>,
) -> Result<Option<serde_json::Value>, String> {
    let db = cairn_core_base::routing::owning_db_for_action_run(&orch.db, action_run_id).await?;
    let now = chrono::Utc::now().timestamp() as i32;
    let output_json = result.as_ref().map(|v| v.to_string());

    if node.node_type == crate::models::RecipeNodeType::Pr {
        let published_head = result
            .as_ref()
            .and_then(|r| r.get("published_head"))
            .and_then(|v| v.as_str())
            .map(str::to_owned);
        let submitted = db.write(|conn| {
            let id = action_run_id.to_owned();
            let output = output_json.clone();
            let published_head = published_head.clone();
            let (outcome, detail) = pr_step_settlement(result.as_ref());
            Box::pin(async move {
                conn.execute("UPDATE action_runs SET status='blocked',output=?2,error_message=NULL WHERE id=?1",
                    params![id.as_str(),output.as_deref()]).await?;
                cairn_workflow::pr_publish_attempts::settle_publish_attempt_conn(conn,&id,outcome,&detail).await?;
                let Some(head) = published_head else { return Ok(None) };
                let mut rows = conn.query("SELECT parent_job_id FROM action_runs WHERE id = ?1", (id.as_str(),)).await?;
                let producer = match rows.next().await? { Some(row) => row.opt_text(0)?, None => None };
                drop(rows);
                let Some(producer) = producer else { return Ok(None) };
                let provenance = crate::merge_requests::submission::Provenance {
                    publish_attempt_id: crate::merge_requests::submission::latest_publish_attempt_id_conn(conn, &id).await?,
                    ..Default::default()
                };
                let outcome = crate::merge_requests::submission::submit_published_head_conn(
                    conn, &producer, &head, &provenance, chrono::Utc::now().timestamp_millis()).await?;
                Ok(Some(outcome))
            })
        }).await.map_err(|e|e.to_string())?;
        if let Some(outcome) = &submitted {
            match outcome.recorded() {
                Some(submission) => {
                    crate::merge_requests::submission::after_recorded(orch, submission).await
                }
                None => log::debug!("PR step {action_run_id} submitted nothing: {outcome:?}"),
            }
        }
        let change = crate::notify::action_run_db_change_for_id(&db, action_run_id, "update").await;
        let _ = orch.services.emitter.emit("db-change", change);
        if let Err(error) = cairn_workflow::pr_publish_attempts::acknowledge_settled_dispatch(
            &crate::workflow_host::runtime(orch),
            action_run_id,
        )
        .await
        {
            log::warn!("Could not acknowledge settled PR dispatch: {error}");
        }
        let pr_action_run = get_action_run(&db, action_run_id).await?;
        crate::execution::advancement::recompute_execution_jobs(orch, &pr_action_run.execution_id)?;
        if let Some(issue_id) = pr_action_run.issue_id.as_deref() {
            let _ = orch.services.emitter.emit(
                "db-change",
                crate::notify::issue_db_change_ids(
                    "update",
                    issue_id,
                    Some(&pr_action_run.project_id),
                ),
            );
        }
        let _ = orch.services.emitter.emit(
            "db-change",
            crate::notify::execution_db_change_ids(
                "update",
                &pr_action_run.execution_id,
                pr_action_run.issue_id.as_deref(),
                &pr_action_run.project_id,
            ),
        );
        if let Some(issue_id) = pr_action_run.issue_id.as_deref() {
            orch.wake_for_issue(issue_id).await;
        }
        action_run_stopped(orch, action_run_id).await;
        return Ok(result);
    }

    update_action_run_complete(&db, action_run_id, output_json.as_deref(), now).await?;

    let change = crate::notify::action_run_db_change_for_id(&db, action_run_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", change);
    action_run_stopped(orch, action_run_id).await;

    Ok(result)
}

fn pr_step_settlement(result: Option<&serde_json::Value>) -> (&'static str, String) {
    if let Some(contribution) = result.and_then(|r| r.get("contribution")) {
        let detail = contribution
            .get("detail")
            .and_then(|v| v.as_str())
            .unwrap_or("contribution handed off");
        return ("contribution", detail.to_owned());
    }
    let url = result
        .and_then(|r| r.get("pr_url"))
        .and_then(|v| v.as_str())
        .unwrap_or("PR published");
    ("published", url.to_owned())
}

pub(crate) async fn action_run_stopped(orch: &Orchestrator, action_run_id: &str) {
    let issue_id = match get_action_run_for_orchestrator(orch, action_run_id).await {
        Ok(action_run) => action_run.issue_id,
        Err(error) => {
            log::warn!("review readiness for stopped action run {action_run_id}: {error}");
            return;
        }
    };
    if let Some(issue_id) = issue_id {
        crate::orchestrator::lifecycle::evaluate_review_readiness(orch, &issue_id).await;
    }
}

pub async fn execute_action_node(
    orch: &Orchestrator,
    action_run_id: &str,
    node: &RecipeNode,
) -> Result<Option<serde_json::Value>, String> {
    log::info!(
        "Executing action node '{}' for action_run {}",
        node.name,
        action_run_id
    );

    let action_run = get_action_run_for_orchestrator(orch, action_run_id).await?;

    let inputs = resolve_action_inputs(orch, &action_run).await?;

    if node.node_type == crate::models::RecipeNodeType::Pr {
        let implementation = find_implementation_context(orch, &action_run).await?;
        if let Some(upstream) = implementation
            .base_branch
            .as_deref()
            .and_then(cairn_common::upstream_base::UpstreamBase::parse)
        {
            let db = cairn_core_base::routing::owning_db_for_execution(
                &orch.db,
                &action_run.execution_id,
            )
            .await?;
            let (title, body) = extract_pr_details(&inputs, orch, &action_run).await?;
            let producing_job_id = action_run
                .parent_job_id
                .as_deref()
                .ok_or("PR action run has no parent_job_id for contribution ownership")?;
            let step = crate::upstream_contributions::cut::publish_step(
                orch,
                &db,
                producing_job_id,
                &action_run.project_id,
                action_run.issue_id.as_deref(),
                &implementation.branch,
                &upstream,
                &title,
                body.as_deref(),
            )
            .await?;
            cairn_workflow::ports::fire_pr_node_port(
                &db,
                &action_run.execution_id,
                &action_run.recipe_node_id,
                "open",
            )
            .await?;
            return Ok(Some(step.output()));
        }
        let opened = orch.pr().handle_pr_node(orch, &action_run, inputs).await?;
        return Ok(Some(match opened.published_head {
            Some(head) => serde_json::json!({ "pr_url": opened.url, "published_head": head }),
            None => serde_json::json!({ "pr_url": opened.url }),
        }));
    }

    let node_config: ActionNodeConfig = node
        .action_config
        .clone()
        .ok_or("Action node has no action config")?;

    let action_db =
        cairn_core_base::routing::owning_db_for_execution(&orch.db, &action_run.execution_id)
            .await?;
    let action_config = get_action_config_for_node(&action_db, &node_config).await?;

    let result = if action_config.is_builtin {
        execute_builtin_action(orch, &action_run, &action_config, inputs).await?
    } else {
        execute_shell_action(orch, &action_run, &action_config, inputs).await?
    };

    log::info!(
        "Action node '{}' completed for action_run {}",
        node.name,
        action_run_id
    );

    Ok(result)
}

pub async fn get_action_run_for_orchestrator(
    orch: &Orchestrator,
    action_run_id: &str,
) -> Result<ActionRun, String> {
    let db = cairn_core_base::routing::owning_db_for_action_run(&orch.db, action_run_id).await?;
    get_action_run(&db, action_run_id).await
}

async fn get_action_config_for_node(
    db: &LocalDb,
    node_config: &ActionNodeConfig,
) -> Result<ActionConfig, String> {
    let config_id =
        node_config
            .action_config_id
            .clone()
            .unwrap_or_else(|| match node_config.action.as_str() {
                "create_pr" => "builtin:create_pr".to_string(),
                "merge_pr" => "builtin:merge_pr".to_string(),
                "close_pr" => "builtin:close_pr".to_string(),
                "close_issue" => "builtin:close_issue".to_string(),
                other => format!("unknown:{other}"),
            });

    if config_id.starts_with("unknown:") {
        return Err(format!(
            "Unknown legacy action: {}",
            config_id.trim_start_matches("unknown:")
        ));
    }

    get_action_config(db, &config_id).await
}

async fn execute_builtin_action(
    orch: &Orchestrator,
    action_run: &ActionRun,
    config: &ActionConfig,
    inputs: HashMap<String, serde_json::Value>,
) -> Result<Option<serde_json::Value>, String> {
    match config.id.as_str() {
        "builtin:create_pr" => handle_create_pr(orch, action_run, inputs).await,
        "builtin:merge_pr" => handle_merge_pr(orch, action_run).await,
        "builtin:close_pr" => handle_close_pr(orch, action_run).await,
        "builtin:close_issue" => handle_close_issue(orch, action_run).await,
        _ => Err(format!("Unknown builtin action: {}", config.id)),
    }
}

async fn execute_shell_action(
    orch: &Orchestrator,
    action_run: &ActionRun,
    config: &ActionConfig,
    inputs: HashMap<String, serde_json::Value>,
) -> Result<Option<serde_json::Value>, String> {
    let template = config
        .command_template
        .as_ref()
        .ok_or("Custom action has no command template")?;

    let command = interpolate_template(template, &inputs);
    log::info!("Executing shell action: {}", command);

    let implementation = find_implementation_context(orch, action_run).await?;
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, &action_run.execution_id)
        .await?;
    let job_id = implementation.job_id.clone();
    let run_id = db
        .query_text(
            "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, id DESC LIMIT 1",
            params![job_id.as_str()],
        )
        .await
        .map_err(|error| format!("Failed to resolve action run identity: {error}"))?
        .ok_or_else(|| format!("Implementation job {job_id} has no authenticated run identity"))?;
    let residence = crate::scratch::ensure_job_scratch_dir(&job_id, None);
    let request = shell_action_request(
        residence.to_string_lossy().into_owned(),
        run_id,
        &command,
        &config.name,
        &action_run.id,
    );
    let output = orch
        .callbacks()
        .dispatch_tool(orch, &request)
        .await
        .into_inner();
    if output.refusal.is_some() {
        return Err(output.content);
    }
    let envelope: cairn_common::read::RunBatchEnvelope = serde_json::from_str(&output.content)
        .map_err(|error| format!("Action executor returned an invalid result: {error}"))?;
    shell_action_result(envelope).map(Some)
}

fn shell_action_request(
    cwd: String,
    run_id: String,
    command: &str,
    action_name: &str,
    action_run_id: &str,
) -> crate::callback::types::McpCallbackRequest {
    crate::callback::types::McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        cwd,
        run_id: Some(run_id),
        tool: "run".to_string(),
        payload: serde_json::json!({
            "commands": [{ "command": command }],
            "sequential": true,
            "commit_msg": format!("action: {action_name}"),
        }),
        tool_use_id: Some(format!("action:{action_run_id}")),
        thread_id: None,
        origin: None,
    }
}

fn shell_action_result(
    envelope: cairn_common::read::RunBatchEnvelope,
) -> Result<serde_json::Value, String> {
    if let Some(over) = &envelope.over_ceiling {
        let bytes = over.items.iter().map(|item| item.bytes).max().unwrap_or(0);
        return Err(format!(
            "Action output was not recorded: the command printed {bytes} bytes, past what one \
             run returns ({} bytes per command, {} per batch). Write large output to a file \
             and print its path instead.",
            over.ceiling_bytes, over.batch_ceiling_bytes
        ));
    }
    if envelope.is_error() {
        let exit_code = envelope.items.iter().find_map(|item| item.exit_code);
        return Err(match exit_code {
            Some(code) if code != 0 => {
                format!(
                    "Action command failed with exit code {code}: {}",
                    envelope.text
                )
            }
            _ => envelope.text,
        });
    }
    if crate::runs::batches::records::envelope_reports_run_failure(&envelope.text) {
        return Err(envelope.text);
    }

    Ok(serde_json::json!({
        "stdout": envelope.text.trim(),
        "stderr": "",
        "exit_code": 0
    }))
}

async fn resolve_action_inputs(
    orch: &Orchestrator,
    action_run: &ActionRun,
) -> Result<HashMap<String, serde_json::Value>, String> {
    let mut inputs = HashMap::new();
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, &action_run.execution_id)
        .await?;

    let snapshot = load_execution_snapshot(&db, &action_run.execution_id).await?;
    let nodes = &snapshot.recipe.nodes;
    let edges = &snapshot.recipe.edges;

    let node_map: HashMap<&str, &RecipeNode> = nodes.iter().map(|n| (n.id.as_str(), n)).collect();

    let context_edges: Vec<&RecipeEdge> = edges
        .iter()
        .filter(|e| {
            e.edge_type.to_string() == "context" && e.target_node_id == action_run.recipe_node_id
        })
        .collect();

    for edge in context_edges {
        let source_node = node_map.get(edge.source_node_id.as_str());

        if let Some(source_node) = source_node {
            if source_node.node_type.to_string() == "trigger" {
                if let Some(issue_id) = &action_run.issue_id {
                    let (title, description) = issue_title_description(&db, issue_id)
                        .await
                        .unwrap_or(("Unknown".to_string(), None));

                    inputs.insert(
                        edge.target_handle.clone(),
                        serde_json::json!({
                            "issue": {
                                "id": issue_id,
                                "title": title,
                                "description": description,
                            }
                        }),
                    );
                }
                continue;
            }

            if source_node.node_type.to_string() == "context" {
                if let Some(ref context_cfg) = source_node.context_config {
                    inputs.insert(
                        edge.target_handle.clone(),
                        serde_json::json!({ "content": context_cfg.content }),
                    );
                }
                continue;
            }

            if source_node.node_type.to_string() == "action" {
                if let Some(output) =
                    source_action_output(&db, &action_run.execution_id, &edge.source_node_id)
                        .await?
                {
                    if let Ok(data) = serde_json::from_str(&output) {
                        inputs.insert(edge.target_handle.clone(), data);
                    }
                }
                continue;
            }
        }

        let source_job =
            source_job_for_node(&db, &action_run.execution_id, &edge.source_node_id).await?;

        if let Some(source_job) = source_job {
            let terminal_name = producer_action_artifact_name(
                &db,
                &snapshot,
                &edge.source_node_id,
                &action_run.recipe_node_id,
            )
            .await?;
            let ctx_self_names: Vec<String> =
                crate::execution::jobs::resolve_ctx_self_schemas_with_snapshot(
                    &snapshot,
                    &edge.source_node_id,
                )
                .into_iter()
                .filter_map(|info| info.artifact_name)
                .collect();
            let load_name = terminal_name
                .as_deref()
                .unwrap_or(edge.source_handle.as_str());

            if let Some(artifact) =
                latest_artifact_for_job(&db, &source_job.id, load_name, &ctx_self_names).await?
            {
                if let Some(field_value) = artifact.data.get(&edge.source_handle) {
                    inputs.insert(edge.target_handle.clone(), field_value.clone());
                } else {
                    inputs.insert(edge.target_handle.clone(), artifact.data);
                }
            }
        }
    }

    Ok(inputs)
}

async fn handle_create_pr(
    orch: &Orchestrator,
    action_run: &ActionRun,
    inputs: HashMap<String, serde_json::Value>,
) -> Result<Option<serde_json::Value>, String> {
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, &action_run.execution_id)
        .await?;
    let implementation = find_implementation_context(orch, action_run).await?;
    if let Some(upstream) = implementation
        .base_branch
        .as_deref()
        .and_then(cairn_common::upstream_base::UpstreamBase::parse)
    {
        return Err(format!(
            "the `create_pr` action cannot publish a branch on the read-only upstream base \
             `{}`: only a recipe's PR node hands such a branch to the contribution request. \
             Nothing was pushed.",
            upstream.declared()
        ));
    }
    let (title, body) = extract_pr_details(&inputs, orch, action_run).await?;
    let producing_job_id = action_run
        .parent_job_id
        .as_deref()
        .ok_or("Action run has no parent_job_id")?;
    let opened = orch
        .pr()
        .open_pr_for_job(
            orch,
            &db,
            producing_job_id,
            &action_run.project_id,
            action_run.issue_id.as_deref(),
            &implementation.branch,
            implementation.base_branch.as_deref(),
            &title,
            body.as_deref(),
        )
        .await?;
    Ok(Some(serde_json::json!({ "pr_url": opened.url })))
}

async fn ensure_resolution_not_blocked(
    orch: &Orchestrator,
    issue_id: &str,
    verb: &str,
) -> Result<(), String> {
    let live_work = crate::issues::status::live_work_for_issue(orch, issue_id).await?;
    if live_work.is_empty() {
        return Ok(());
    }
    let listed: Vec<String> = live_work
        .iter()
        .map(crate::issues::status::LiveJob::summary)
        .collect();
    Err(format!(
        "Refusing to mark issue {verb} while it still has live work: {}. Finish or stop that work first.",
        listed.join(", ")
    ))
}

async fn handle_merge_pr(
    orch: &Orchestrator,
    action_run: &ActionRun,
) -> Result<Option<serde_json::Value>, String> {
    let mr_job_id = find_mr_job_id_for_action(orch, action_run).await?;

    let result = orch
        .pr()
        .merge_pr_for_job(
            orch,
            &mr_job_id,
            None,
            Some(
                crate::merge_requests::resolution::PrResolutionAttribution::internal(
                    "recipe-merge-action",
                    action_run.id.clone(),
                ),
            ),
            None,
        )
        .await?;
    Ok(Some(
        serde_json::json!({ "merged": true, "result": result }),
    ))
}

async fn handle_close_pr(
    orch: &Orchestrator,
    action_run: &ActionRun,
) -> Result<Option<serde_json::Value>, String> {
    let mr_job_id = find_mr_job_id_for_action(orch, action_run).await?;
    orch.pr()
        .close_pr_for_job(
            orch,
            &mr_job_id,
            Some(
                crate::merge_requests::resolution::PrResolutionAttribution::internal(
                    "recipe-close-action",
                    action_run.id.clone(),
                ),
            ),
        )
        .await?;
    Ok(Some(serde_json::json!({ "closed": true })))
}

async fn handle_close_issue(
    orch: &Orchestrator,
    action_run: &ActionRun,
) -> Result<Option<serde_json::Value>, String> {
    let issue_id = action_run
        .issue_id
        .as_ref()
        .ok_or("close_issue requires an issue context")?;

    ensure_resolution_not_blocked(orch, issue_id, "closed").await?;

    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, &action_run.execution_id)
        .await?;
    crate::issues::status::resolve_terminal(
        orch,
        &db,
        issue_id,
        crate::transitions::Resolution::Closed,
        crate::issues::status::StopFailure::Refuses,
    )
    .await
    .map_err(|e| format!("Failed to resolve issue as closed: {}", e))?;

    let issue = crate::issues::crud::get(&db, issue_id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Issue not found after close: {issue_id}"))?;
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::issue_db_change(&issue, "update"),
    );

    Ok(Some(serde_json::json!({ "closed": true })))
}

async fn find_mr_job_id_for_action(
    orch: &Orchestrator,
    action_run: &ActionRun,
) -> Result<String, String> {
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, &action_run.execution_id)
        .await?;
    find_mr_job_id_for_execution(&db, &action_run.execution_id).await
}

pub async fn extract_pr_details(
    inputs: &HashMap<String, serde_json::Value>,
    orch: &Orchestrator,
    action_run: &ActionRun,
) -> Result<(String, Option<String>), String> {
    if let Some(title) = inputs.get("title").and_then(|v| v.as_str()) {
        let body = inputs
            .get("body")
            .and_then(|v| v.as_str())
            .map(String::from);
        return Ok((title.to_string(), body));
    }

    if let Some(pr_details) = inputs.get("pr_details") {
        let title = pr_details.get("title").and_then(|v| v.as_str());
        let body = pr_details
            .get("body")
            .and_then(|v| v.as_str())
            .map(String::from);
        if let Some(title) = title {
            return Ok((title.to_string(), body));
        }
    }

    for value in inputs.values() {
        if let Some(obj) = value.as_object() {
            if let Some(title) = obj.get("title").and_then(|v| v.as_str()) {
                let body = obj.get("body").and_then(|v| v.as_str()).map(String::from);
                log::info!("Found PR title/body in nested input object");
                return Ok((title.to_string(), body));
            }
        }
    }

    if let Some(issue_id) = &action_run.issue_id {
        let db =
            cairn_core_base::routing::owning_db_for_execution(&orch.db, &action_run.execution_id)
                .await?;
        let (title, description) = issue_title_description(&db, issue_id).await?;

        log::info!("Using issue title/description as PR fallback");
        return Ok((title, description));
    }

    Err("Could not determine PR title - no inputs or issue found".to_string())
}

#[derive(Debug, Clone)]
pub struct ImplementationContext {
    pub job_id: String,
    pub branch: String,
    pub base_branch: Option<String>,
}

pub async fn find_implementation_context(
    orch: &Orchestrator,
    action_run: &ActionRun,
) -> Result<ImplementationContext, String> {
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, &action_run.execution_id)
        .await?;
    let snapshot = load_execution_snapshot(&db, &action_run.execution_id).await?;
    let edges = snapshot.recipe.edges;

    let context_edges: Vec<&RecipeEdge> = edges
        .iter()
        .filter(|e| {
            e.edge_type.to_string() == "context" && e.target_node_id == action_run.recipe_node_id
        })
        .collect();

    for edge in context_edges {
        if let Some(context) =
            implementation_job_for_node(&db, &action_run.execution_id, &edge.source_node_id).await?
        {
            log::info!("Found implementation context: branch={}", context.branch);
            return Ok(context);
        }
    }

    if let Some(context) = latest_complete_implementation_job(&db, &action_run.execution_id).await?
    {
        return Ok(context);
    }

    Err("No implementation job found with a durable branch coordinate".to_string())
}

async fn load_execution_snapshot(
    db: &LocalDb,
    execution_id: &str,
) -> Result<ExecutionSnapshot, String> {
    let execution_id = execution_id.to_string();
    let snapshot_json: String = db
        .read(|conn| {
            let execution_id = execution_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT snapshot FROM executions WHERE id = ?1",
                        (execution_id.as_str(),),
                    )
                    .await?;
                let row = rows
                    .next()
                    .await?
                    .ok_or_else(|| DbError::Row("execution not found".to_string()))?;
                row.opt_text(0)?
                    .ok_or_else(|| DbError::Row("execution has no snapshot".to_string()))
            })
        })
        .await
        .map_err(|e| format!("Failed to get execution: {}", e))?;

    serde_json::from_str(&snapshot_json)
        .map_err(|e| format!("Failed to parse execution snapshot: {}", e))
}

async fn get_action_run(db: &LocalDb, action_run_id: &str) -> Result<ActionRun, String> {
    let action_run_id = action_run_id.to_string();
    db.read(|conn| {
        let action_run_id = action_run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, execution_id, recipe_node_id, action_config_id, issue_id,
                            project_id, status, inputs, output, error_message, started_at,
                            completed_at, created_at, parent_job_id, uri_segment
                     FROM action_runs
                     WHERE id = ?1",
                    (action_run_id.as_str(),),
                )
                .await?;
            rows.next()
                .await?
                .map(|row| action_run_from_row(&row))
                .transpose()?
                .ok_or_else(|| DbError::Row("action_run not found".to_string()))
        })
    })
    .await
    .map_err(|e| format!("Failed to load action_run: {}", e))
}

async fn get_action_config(db: &LocalDb, config_id: &str) -> Result<ActionConfig, String> {
    let config_id = config_id.to_string();
    db.read(|conn| {
        let config_id = config_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, name, description, command_template, input_schema,
                            output_schema, is_builtin, workspace_id, project_id,
                            created_at, updated_at, tool_name, tool_description
                     FROM action_configs
                     WHERE id = ?1",
                    (config_id.as_str(),),
                )
                .await?;
            rows.next()
                .await?
                .map(|row| action_config_from_row(&row))
                .transpose()?
                .ok_or_else(|| DbError::Row("action_config not found".to_string()))
        })
    })
    .await
    .map_err(|e| format!("Action config not found: {}", e))
}

async fn update_action_run_complete(
    db: &LocalDb,
    action_run_id: &str,
    output_json: Option<&str>,
    now: i32,
) -> Result<(), String> {
    let action_run_id = action_run_id.to_string();
    let output_json = output_json.map(ToOwned::to_owned);
    db.execute(
        "UPDATE action_runs
         SET status = 'complete',
             output = ?1,
             completed_at = ?2
         WHERE id = ?3",
        params![output_json.as_deref(), now, action_run_id.as_str()],
    )
    .await
    .map(|_| ())
    .map_err(|e| format!("Failed to update action_run: {}", e))
}

async fn issue_title_description(
    db: &LocalDb,
    issue_id: &str,
) -> Result<(String, Option<String>), String> {
    let issue_id = issue_id.to_string();
    db.read(|conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT title, description FROM issues WHERE id = ?1",
                    (issue_id.as_str(),),
                )
                .await?;
            let row = rows
                .next()
                .await?
                .ok_or_else(|| DbError::Row("issue not found".to_string()))?;
            Ok((row.text(0)?, row.opt_text(1)?))
        })
    })
    .await
    .map_err(|e| format!("Failed to get issue: {}", e))
}

async fn source_action_output(
    db: &LocalDb,
    execution_id: &str,
    recipe_node_id: &str,
) -> Result<Option<String>, String> {
    let execution_id = execution_id.to_string();
    let recipe_node_id = recipe_node_id.to_string();
    db.query_opt_text(
        "SELECT output
         FROM action_runs
         WHERE execution_id = ?1
           AND recipe_node_id = ?2
         LIMIT 1",
        params![execution_id.as_str(), recipe_node_id.as_str()],
    )
    .await
    .map_err(|e| format!("Failed to query source action output: {}", e))
}

struct SourceJob {
    id: String,
}

async fn source_job_for_node(
    db: &LocalDb,
    execution_id: &str,
    recipe_node_id: &str,
) -> Result<Option<SourceJob>, String> {
    let execution_id = execution_id.to_string();
    let recipe_node_id = recipe_node_id.to_string();
    db.read(|conn| {
        let execution_id = execution_id.clone();
        let recipe_node_id = recipe_node_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id
                     FROM jobs
                     WHERE execution_id = ?1
                       AND recipe_node_id = ?2
                       AND status <> 'cancelled'
                     ORDER BY created_at DESC
                     LIMIT 1",
                    (execution_id.as_str(), recipe_node_id.as_str()),
                )
                .await?;
            rows.next()
                .await?
                .map(|row| Ok(SourceJob { id: row.text(0)? }))
                .transpose()
        })
    })
    .await
    .map_err(|e| format!("Failed to query source job: {}", e))
}

async fn producer_action_artifact_name(
    db: &LocalDb,
    snapshot: &ExecutionSnapshot,
    producer_node_id: &str,
    target_node_id: &str,
) -> Result<Option<String>, String> {
    let snapshot = snapshot.clone();
    let producer_node_id = producer_node_id.to_string();
    let target_node_id = target_node_id.to_string();
    db.read(move |conn| {
        let snapshot = snapshot.clone();
        let producer_node_id = producer_node_id.clone();
        let target_node_id = target_node_id.clone();
        Box::pin(async move {
            if let Some(name) = cairn_workflow::inputs::pr_publish_artifact_name_conn(
                conn,
                &snapshot,
                &producer_node_id,
                &target_node_id,
            )
            .await?
            {
                return Ok(Some(name));
            }
            Ok::<_, DbError>(
                crate::execution::jobs::find_downstream_artifact_schema_with_snapshot_conn(
                    conn,
                    &snapshot,
                    &producer_node_id,
                )
                .await?
                .and_then(|info| info.artifact_name),
            )
        })
    })
    .await
    .map_err(|e| format!("Failed to resolve producer terminal artifact name: {e}"))
}

async fn latest_artifact_for_job(
    db: &LocalDb,
    job_id: &str,
    output_name: &str,
    exclude_from_fallback: &[String],
) -> Result<Option<Artifact>, String> {
    let job_id = job_id.to_string();
    let output_name = output_name.to_string();
    let exclude_from_fallback = exclude_from_fallback.to_vec();
    db.read(|conn| {
        let job_id = job_id.clone();
        let output_name = output_name.clone();
        let exclude_from_fallback = exclude_from_fallback.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, job_id, artifact_type, schema_version, data, version,
                            parent_version_id, output_name, created_at, updated_at, seen_at, confirmed
                     FROM artifacts
                     WHERE job_id = ?1
                       AND output_name = ?2
                     ORDER BY version DESC
                     LIMIT 1",
                    (job_id.as_str(), output_name.as_str()),
                )
                .await?;
            if let Some(row) = rows.next().await? {
                return Ok(Some(artifact_from_row(&row)?));
            }

            let mut rows = conn
                .query(
                    "SELECT id, job_id, artifact_type, schema_version, data, version,
                            parent_version_id, output_name, created_at, updated_at, seen_at, confirmed
                     FROM artifacts
                     WHERE job_id = ?1
                     ORDER BY version DESC",
                    (job_id.as_str(),),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let artifact = artifact_from_row(&row)?;
                if let Some(name) = artifact.output_name.as_deref() {
                    if exclude_from_fallback.iter().any(|excluded| excluded == name) {
                        continue;
                    }
                }
                return Ok(Some(artifact));
            }
            Ok(None)
        })
    })
    .await
    .map_err(|e| format!("Failed to query artifact: {}", e))
}

async fn implementation_job_for_node(
    db: &LocalDb,
    execution_id: &str,
    recipe_node_id: &str,
) -> Result<Option<ImplementationContext>, String> {
    let execution_id = execution_id.to_string();
    let recipe_node_id = recipe_node_id.to_string();
    db.read(|conn| {
        let execution_id = execution_id.clone();
        let recipe_node_id = recipe_node_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, branch, base_branch
                     FROM jobs
                     WHERE execution_id = ?1
                       AND recipe_node_id = ?2
                       AND branch IS NOT NULL
                       AND status <> 'cancelled'
                     ORDER BY created_at DESC
                     LIMIT 1",
                    (execution_id.as_str(), recipe_node_id.as_str()),
                )
                .await?;
            rows.next()
                .await?
                .map(|row| {
                    Ok(ImplementationContext {
                        job_id: row.text(0)?,
                        branch: row.text(1)?,
                        base_branch: row.opt_text(2)?,
                    })
                })
                .transpose()
        })
    })
    .await
    .map_err(|e| format!("Failed to query implementation job: {}", e))
}

async fn latest_complete_implementation_job(
    db: &LocalDb,
    execution_id: &str,
) -> Result<Option<ImplementationContext>, String> {
    let execution_id = execution_id.to_string();
    db.read(|conn| {
        let execution_id = execution_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, branch, base_branch
                     FROM jobs
                     WHERE execution_id = ?1
                       AND branch IS NOT NULL
                       AND status = 'complete'
                     ORDER BY completed_at DESC
                     LIMIT 1",
                    (execution_id.as_str(),),
                )
                .await?;
            rows.next()
                .await?
                .map(|row| {
                    Ok(ImplementationContext {
                        job_id: row.text(0)?,
                        branch: row.text(1)?,
                        base_branch: row.opt_text(2)?,
                    })
                })
                .transpose()
        })
    })
    .await
    .map_err(|e| format!("Failed to query job: {}", e))
}

async fn find_mr_job_id_for_execution(db: &LocalDb, execution_id: &str) -> Result<String, String> {
    let execution_id = execution_id.to_string();
    db.query_text(
        "SELECT mr.job_id
         FROM merge_requests mr
         INNER JOIN jobs j ON mr.job_id = j.id
         WHERE j.execution_id = ?1
         LIMIT 1",
        params![execution_id.as_str()],
    )
    .await
    .and_then(|value| {
        value.ok_or_else(|| DbError::Row("No merge request found for this execution".into()))
    })
    .map_err(|e| format!("Failed to query merge request: {}", e))
}

fn action_config_from_row(row: &cairn_db::turso::Row) -> Result<ActionConfig, DbError> {
    let input_schema = parse_json_option(row.opt_text(4)?, "input_schema")?;
    let output_schema = parse_json_option(row.opt_text(5)?, "output_schema")?;

    Ok(ActionConfig {
        id: row.text(0)?,
        name: row.text(1)?,
        description: row.text(2)?,
        command_template: row.opt_text(3)?,
        input_schema,
        output_schema,
        is_builtin: row.i64(6)? != 0,
        workspace_id: row.opt_text(7)?,
        project_id: row.opt_text(8)?,
        created_at: row.i64(9)?,
        updated_at: row.i64(10)?,
        tool_name: row.opt_text(11)?,
        tool_description: row.opt_text(12)?,
    })
}

fn artifact_from_row(row: &cairn_db::turso::Row) -> Result<Artifact, DbError> {
    let data = serde_json::from_str(&row.text(4)?)
        .map_err(|error| DbError::Row(format!("invalid artifact data JSON: {error}")))?;

    Ok(Artifact {
        id: row.text(0)?,
        job_id: row.opt_text(1)?,
        artifact_type: row.text(2)?,
        schema_version: row.i64(3)? as i32,
        data,
        version: row.i64(5)? as i32,
        parent_version_id: row.opt_text(6)?,
        output_name: row.opt_text(7)?,
        created_at: row.i64(8)?,
        updated_at: row.i64(9)?,
        seen_at: row.opt_i64(10)?,
        confirmed: row.i64(11)? != 0,
    })
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::{LocalDb, Orchestrator};

    pub async fn test_db() -> LocalDb {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("actions.db"))
            .await
            .unwrap();
        std::mem::forget(temp);
        db
    }

    pub async fn lock_orchestrator() -> Orchestrator {
        let root = tempfile::tempdir().unwrap().keep();
        let search = std::sync::Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(root.join("search")).unwrap(),
        );
        Orchestrator::builder(
            std::sync::Arc::new(cairn_core_base::db::DbState::new(
                std::sync::Arc::new(test_db().await),
                search,
            )),
            std::sync::Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new().build(),
            ),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }
}

#[cfg(test)]
mod tests {
    use super::testing::{lock_orchestrator, test_db};
    use super::*;
    #[tokio::test]
    async fn recipe_close_releases_endorsements() {
        let orch = lock_orchestrator().await;
        let db = &orch.db.local;
        db.execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('release-project','default','Release','release','/tmp/release',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
             VALUES('release-issue','release-project',1,'Release','backlog',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
             VALUES('release-exec','recipe','release-issue','release-project','complete',1,1);",
        )
        .await
        .unwrap();
        crate::issues::crud::endorsement_lifecycle_tests::seed(db, "release-issue").await;
        let action = ActionRun {
            id: "release-action".into(),
            execution_id: "release-exec".into(),
            recipe_node_id: "close".into(),
            action_config_id: "builtin:close_issue".into(),
            issue_id: Some("release-issue".into()),
            project_id: "release-project".into(),
            status: "running".parse().unwrap(),
            inputs: None,
            output: None,
            error_message: None,
            started_at: Some(1),
            completed_at: None,
            created_at: 1,
            parent_job_id: None,
            uri_segment: Some("close".into()),
        };
        handle_close_issue(&orch, &action).await.unwrap();
        crate::issues::crud::endorsement_lifecycle_tests::assert_released(
            db,
            "release-issue",
            "closed",
        )
        .await;
    }

    #[test]
    fn the_recipe_merge_routes_once_through_the_canonical_boundary() {
        let source = include_str!("actions.rs");
        let start = source
            .find("async fn handle_merge_pr(")
            .expect("handle_merge_pr exists");
        let end = start
            + source[start..]
                .find("\n}\n")
                .expect("handle_merge_pr has a closing brace");
        let body = &source[start..end];
        assert_eq!(body.matches("merge_pr_for_job(").count(), 1, "{body}");
        for probe in [
            "source_conflict_report",
            "conflict_recovery_hint",
            "Refusing to merge",
            "ensure_resolution_not_blocked",
        ] {
            assert!(
                !body.contains(probe),
                "handle_merge_pr must not decide `{probe}` itself"
            );
        }
    }

    #[tokio::test]
    async fn pr_input_resolves_to_create_pr_not_higher_versioned_ctx_self() {
        let db = test_db().await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-1','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-1','w-1','P','p','/tmp/p',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-1','p-1',1,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-1','recipe-1','i-1','p-1','running',1,1,'{}')", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-coord','e-1','coord','i-1','p-1','complete','coord','coord',1,1)", ()).await?;
                conn.execute("INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at) VALUES ('a-pr','j-coord','create-pr',1,'{\"title\":\"Real PR\",\"body\":\"ship it\"}',1,'create-pr',1,1)", ()).await?;
                conn.execute("INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at) VALUES ('a-plan','j-coord','plan',1,'{\"title\":\"Plan doc\",\"content\":\"living doc\"}',2,'plan',1,1)", ()).await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();

        let exclude = vec!["plan".to_string()];

        let by_name = latest_artifact_for_job(&db, "j-coord", "create-pr", &exclude)
            .await
            .unwrap()
            .expect("create-pr artifact");
        assert_eq!(by_name.output_name.as_deref(), Some("create-pr"));

        let by_handle = latest_artifact_for_job(&db, "j-coord", "context-out", &exclude)
            .await
            .unwrap()
            .expect("fallback resolves to create-pr");
        assert_eq!(by_handle.output_name.as_deref(), Some("create-pr"));

        let plan = latest_artifact_for_job(&db, "j-coord", "plan", &[])
            .await
            .unwrap()
            .expect("plan artifact still present");
        assert_eq!(plan.output_name.as_deref(), Some("plan"));
    }

    #[tokio::test]
    async fn completing_a_pr_node_never_executes_a_declared_merge() {
        use crate::models::{
            ExecutionSnapshot, RecipeSnapshot, RecipeTrigger, TriggerContext, TriggerType,
        };
        use crate::orchestrator::OrchestratorBuilder;
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::SearchIndex;
        use std::collections::HashMap;
        use std::sync::Arc;

        for (case, action_params) in [
            ("default", serde_json::json!({})),
            (
                "former-auto-merge",
                serde_json::json!({ "action": "merge" }),
            ),
        ] {
            let node = RecipeNode {
                id: "pr".to_string(),
                node_type: crate::models::RecipeNodeType::Pr,
                name: "PR".to_string(),
                position: crate::models::NodePosition { x: 0.0, y: 0.0 },
                parent_id: None,
                trigger_config: None,
                agent_config: None,
                action_config: Some(ActionNodeConfig {
                    action_config_id: None,
                    action: String::new(),
                    action_params,
                    input_schema: None,
                    output_schema: None,
                }),
                checkpoint_config: None,
                artifact_config: None,
                condition_config: None,
                decision_config: None,
                context_config: None,
            };
            let snapshot = ExecutionSnapshot::new(
                RecipeSnapshot {
                    id: "recipe".to_string(),
                    name: "Recipe".to_string(),
                    description: None,
                    trigger: RecipeTrigger::Manual,
                    nodes: vec![node.clone()],
                    edges: vec![],
                },
                HashMap::new(),
                HashMap::new(),
                TriggerContext {
                    issue_id: Some("i-pr".to_string()),
                    project_id: "p-pr".to_string(),
                    trigger_type: TriggerType::Manual,
                    event_payload: None,
                    initiated_via: None,
                },
            )
            .to_json()
            .unwrap();
            let temp = tempfile::tempdir().unwrap();
            let local = Arc::new(
                LocalDb::open_migrated_for_test(temp.path().join("pr.db"))
                    .await
                    .unwrap(),
            );
            local.write(|conn| {
                let snapshot = snapshot.clone();
                Box::pin(async move {
                    conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-pr','default','P','p','/tmp/p',1,1)", ()).await?;
                    conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-pr','p-pr',1,'PR','active','none',1,1)", ()).await?;
                    conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-pr','recipe','i-pr','p-pr','running',1,1,?1)", params![snapshot.as_str()]).await?;
                    conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, node_name, uri_segment, branch, created_at, updated_at) VALUES ('j-pr','e-pr','builder','i-pr','p-pr','complete','Builder','builder','agent/p-1-builder',1,1)", ()).await?;
                    conn.execute("INSERT INTO action_runs (id, execution_id, recipe_node_id, action_config_id, issue_id, project_id, status, parent_job_id, created_at) VALUES ('ar-pr','e-pr','pr','builtin:pr','i-pr','p-pr','running','j-pr',1)", ()).await?;
                    Ok::<_, DbError>(())
                })
            }).await.unwrap();
            let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
            let db = Arc::new(DbState::new(local.clone(), search));
            let orch = OrchestratorBuilder::new(
                db,
                Arc::new(TestServicesBuilder::new().build()),
                temp.path().join("config"),
                crate::surface_testing::surface_ports(),
            )
            .boot_at(0)
            .build();

            complete_action_run(&orch, "ar-pr", &node, None)
                .await
                .unwrap_or_else(|error| panic!("{case}: {error}"));
            assert_eq!(
                local
                    .query_text("SELECT status FROM action_runs WHERE id='ar-pr'", ())
                    .await
                    .unwrap()
                    .as_deref(),
                Some("blocked"),
                "{case} must await an explicit merge"
            );
        }
    }

    fn run_envelope(
        text: &str,
        over_ceiling: Option<cairn_common::read::OverCeiling>,
    ) -> cairn_common::read::RunBatchEnvelope {
        cairn_common::read::RunBatchEnvelope {
            text: text.to_string(),
            images: vec![],
            invalid_input: false,
            data: None,
            over_ceiling,
            items: Vec::new(),
            batch: None,
            handle: None,
            timeout_summary: None,
        }
    }

    #[test]
    fn a_shell_action_fails_from_its_items_exit_status_not_its_text() {
        use cairn_common::read::{RunItemEnd, RunItemStatus};
        let envelope = cairn_common::read::RunBatchEnvelope {
            items: vec![RunItemStatus {
                exit_code: Some(3),
                ended: RunItemEnd::Exited,
                succeeded: false,
            }],
            ..run_envelope("partial output, no exit line", None)
        };
        let error = shell_action_result(envelope).unwrap_err();
        assert!(error.contains("exit code 3"), "{error}");

        let timed_out = cairn_common::read::RunBatchEnvelope {
            items: vec![RunItemStatus::failed(RunItemEnd::TimedOut)],
            ..run_envelope("Command timed out after 10ms", None)
        };
        assert!(shell_action_result(timed_out).is_err());
    }

    #[test]
    fn a_shell_action_records_its_whole_output() {
        let request =
            shell_action_request("/tmp".into(), "run".into(), "make report", "report", "ar");
        assert!(!request.is_model_facing());

        let stdout = format!("{}the verdict line", "build log line\n".repeat(10_000));
        let result = shell_action_result(run_envelope(&stdout, None)).unwrap();
        assert_eq!(result["stdout"], stdout.as_str());
        assert_eq!(result["exit_code"], 0);
    }

    #[test]
    fn a_shell_action_whose_output_was_refused_fails_instead_of_recording_the_refusal() {
        let over = cairn_common::read::OverCeiling {
            ceiling_bytes: 8 << 20,
            batch_ceiling_bytes: 12 << 20,
            items: vec![cairn_common::read::OverCeilingItem {
                index: 0,
                header: "make report".into(),
                bytes: 9 << 20,
            }],
        };
        shell_action_result(run_envelope("refused: output too large", Some(over))).unwrap_err();
    }
}
