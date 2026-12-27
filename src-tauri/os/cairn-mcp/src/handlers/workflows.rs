use crate::handlers::run::claim_batch_tool_use_id;
use crate::handlers::skills_resources::{current_run_source, project_source_by_key};
use cairn_core::artifacts::writes::validate_against_schema;
use cairn_core::config::workflows::{get_workflow, WorkflowBranchMode};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::execution::delegation::{
    spawn_workflow_packets, SpawnWorkflowPacketsInput,
};
use cairn_core::internal::execution::jobs::CallBranchPolicy;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::types::RunItem;
use cairn_core::internal::runs::tool_use_correlation::Claim;
use cairn_uri::CairnResource;

pub(crate) fn detect_workflow_target(commands: &[RunItem]) -> Option<(Option<String>, String)> {
    for item in commands {
        if let Some(target) = item.target.as_deref() {
            match cairn_uri::parse_uri(target) {
                Some(CairnResource::Workflow { workflow_id }) => return Some((None, workflow_id)),
                Some(CairnResource::ProjectWorkflow {
                    project,
                    workflow_id,
                }) => return Some((Some(project), workflow_id)),
                _ => {}
            }
        }
    }
    None
}

pub(crate) async fn invoke_workflow(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: Option<String>,
    workflow_id: String,
    item: &RunItem,
) -> String {
    let source = match project.as_deref() {
        Some(key) => match project_source_by_key(orch, key).await {
            Ok(source) => Some(source),
            Err(e) => return format!("Project `{key}` not found: {e}"),
        },
        None => match current_run_source(orch, request).await {
            Ok(source) => source,
            Err(e) => return format!("Could not resolve this project's config source: {e}"),
        },
    };

    let roots = cairn_core::config::library_roots::roots(&orch.config_dir, source.as_ref());
    let workflow = match get_workflow(&roots, &workflow_id) {
        Ok(Some(workflow)) => workflow,
        Ok(None) => return format!("Workflow not found: {workflow_id}"),
        Err(e) => return format!("Error loading workflow `{workflow_id}`: {e}"),
    };

    drop(roots);
    let args_value = item
        .payload
        .as_ref()
        .and_then(|p| p.args_json.clone())
        .unwrap_or_else(|| serde_json::json!({}));
    if !args_value.is_object() {
        return "Workflow args_json must be a JSON object.".to_string();
    }
    if let Some(schema) = workflow.args_schema.as_ref() {
        if let Err(e) = validate_against_schema(schema, &args_value) {
            return format!("Workflow `{workflow_id}` args validation failed.\n\n{e}");
        }
    }
    let args_json = args_value.to_string();

    let background = item.background.unwrap_or(false);
    let parent_tool_use_id = invoking_run_call(orch, request).await;

    let response = spawn_workflow_packets(
        orch,
        SpawnWorkflowPacketsInput {
            recorded_view: workflow.recorded_view,
            run_id: request.run_id.as_deref(),
            model_facing: request.is_model_facing(),
            workflow_id: &workflow_id,
            script_path: workflow.script_path.clone(),
            output_schema: workflow.output.clone(),
            args_json,
            branch_policy: match workflow.branch {
                WorkflowBranchMode::None => CallBranchPolicy::None,
                WorkflowBranchMode::Inherit => CallBranchPolicy::Inherit,
            },
            parent_tool_use_id: parent_tool_use_id.as_deref(),
            background,
        },
    )
    .await;

    response.result
}

async fn invoking_run_call(orch: &Orchestrator, request: &McpCallbackRequest) -> Option<String> {
    if let Some(id) = request.tool_use_id.clone() {
        return Some(id);
    }
    let (ctx, db) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request)
        .await
        .ok()?;
    let turn_id = orch.process_state.get_current_turn_id(&ctx.run_id)?;
    match claim_batch_tool_use_id(&db, &ctx.run_id, &turn_id, &request.payload).await {
        Claim::One(id) => Some(id),
        Claim::None => {
            log::warn!(
                "workflow invocation for run {} found no unanswered `run` call of its own in the transcript; its result will resume as a visible continuation event rather than under the call",
                ctx.run_id
            );
            None
        }
        Claim::Ambiguous(count) => {
            log::warn!(
                "workflow invocation for run {} matches {count} indistinguishable open `run` calls, so it cannot claim one without risking another call's answer; its result will resume as a visible continuation event",
                ctx.run_id
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use serde_json::{json, Value};
    use std::sync::Arc;

    const RUN_ID: &str = "wf-caller-run";
    const TURN_ID: &str = "wf-caller-turn";

    async fn seeded_caller() -> (Orchestrator, Arc<LocalDb>) {
        let local = Arc::new(
            LocalDb::open_migrated_for_test(
                tempfile::tempdir().unwrap().keep().join("workflows.db"),
            )
            .await
            .unwrap(),
        );
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',1,'T','active',1,1)",
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)",
            "INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, agent_config_id, status, uri_segment, created_at, updated_at) VALUES ('j','e','i','p','Builder','agent-1','running','builder',1,1)",
            "INSERT INTO sessions (id, job_id, status, created_at, updated_at) VALUES ('s','j','open',1,1)",
        ] {
            local.execute(sql, ()).await.unwrap();
        }
        local
            .execute(
                "INSERT INTO runs (id, project_id, issue_id, job_id, session_id, status, created_at, updated_at) VALUES (?1,'p','i','j','s','live',1,1)",
                (RUN_ID,),
            )
            .await
            .unwrap();
        local
            .execute(
                "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at) VALUES (?1,'s',?2,'j',1,'running','initial',1,1)",
                (TURN_ID, RUN_ID),
            )
            .await
            .unwrap();
        local
            .execute(
                "UPDATE jobs SET current_session_id = 's', current_turn_id = ?1 WHERE id = 'j'",
                (TURN_ID,),
            )
            .await
            .unwrap();

        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let orch = OrchestratorBuilder::new(
            Arc::new(DbState::new(local.clone(), search)),
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();

        {
            let mut processes = orch.process_state.processes.lock().unwrap();
            processes.register(
                RUN_ID.to_string(),
                cairn_core::internal::agent_process::process::RunHandle::new(
                    Arc::new(std::sync::Mutex::new(None)),
                    Arc::new(std::sync::Mutex::new(None)),
                    Some("s".to_string()),
                    Some("j".to_string()),
                ),
            );
        }
        assert!(
            orch.process_state.begin_turn(RUN_ID, TURN_ID),
            "the seeded run must carry an open turn"
        );
        assert_eq!(
            orch.process_state.get_current_turn_id(RUN_ID).as_deref(),
            Some(TURN_ID)
        );
        (orch, local)
    }

    fn workflow_batch() -> Value {
        json!({
            "commands": [{
                "target": "cairn://workflows/deep-research",
                "description": "Deep research: uniform-interface design lineage",
                "payload": {"args_json": {"maxSources": 12, "question": "why"}}
            }]
        })
    }

    async fn record_run_calls(db: &LocalDb, calls: &[(&str, Value)]) {
        let tool_uses: Vec<Value> = calls
            .iter()
            .map(|(id, input)| json!({"id": id, "name": "mcp__cairn__run", "input": input}))
            .collect();
        db.execute(
            "INSERT INTO events(id,run_id,turn_id,sequence,timestamp,event_type,data,created_at)
             VALUES('ev',?1,?2,1,1,'assistant',?3,1)",
            (
                RUN_ID,
                TURN_ID,
                json!({"toolUses": tool_uses}).to_string().as_str(),
            ),
        )
        .await
        .unwrap();
    }

    fn mcp_request(payload: Value) -> McpCallbackRequest {
        McpCallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp/wt".to_string(),
            run_id: Some(RUN_ID.to_string()),
            tool: "run".to_string(),
            payload,
            tool_use_id: None,
            origin: None,
        }
    }

    #[tokio::test]
    async fn a_sibling_run_call_in_the_same_event_is_not_claimed() {
        let (orch, db) = seeded_caller().await;
        record_run_calls(
            &db,
            &[
                ("toolu_workflow", workflow_batch()),
                (
                    "toolu_sibling",
                    json!({"commands": [{"command": "bun run check:rust"}]}),
                ),
            ],
        )
        .await;

        assert_eq!(
            invoking_run_call(&orch, &mcp_request(workflow_batch())).await,
            Some("toolu_workflow".to_string())
        );
    }

    #[tokio::test]
    async fn an_uncorrelatable_invocation_yields_no_id_rather_than_a_synthetic_one() {
        let (orch, db) = seeded_caller().await;
        record_run_calls(
            &db,
            &[(
                "toolu_unrelated",
                json!({"commands": [{"command": "echo hi"}]}),
            )],
        )
        .await;

        assert_eq!(
            invoking_run_call(&orch, &mcp_request(workflow_batch())).await,
            None
        );
    }

    #[tokio::test]
    async fn the_native_tool_loops_own_id_is_used_verbatim() {
        let (orch, _db) = seeded_caller().await;
        let request = McpCallbackRequest {
            tool_use_id: Some("toolu_native_loop".to_string()),
            ..mcp_request(workflow_batch())
        };

        assert_eq!(
            invoking_run_call(&orch, &request).await,
            Some("toolu_native_loop".to_string())
        );
    }
}
