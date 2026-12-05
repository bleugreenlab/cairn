use super::CODEX_BACKEND_NAME;
use crate::agent_process::toolkits::CORE_VERBS;
use crate::backends::run_state::run_backend_db;
use crate::orchestrator::Orchestrator;
use crate::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_models::codex::app_server::AppServerClient;
use serde_json::Value;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

fn codex_mcp_elicitation_accept_payload() -> Value {
    serde_json::json!({
        "action": "accept",
        "content": Value::Null,
        "_meta": Value::Null
    })
}

pub fn extract_codex_mcp_elicitation_cairn_tool_name(params: &Value) -> Option<String> {
    if params.get("serverName").and_then(|v| v.as_str()) != Some("cairn") {
        return None;
    }

    let tool_name = params
        .get("toolName")
        .and_then(|v| v.as_str())
        .or_else(|| {
            params
                .get("_meta")
                .and_then(|v| v.as_object())
                .and_then(|meta| meta.get("toolName").or_else(|| meta.get("tool_name")))
                .and_then(|v| v.as_str())
        })
        .or_else(|| {
            params
                .get("message")
                .and_then(|v| v.as_str())
                .and_then(extract_codex_mcp_tool_name_from_message)
        })?;

    Some(format!("mcp__cairn__{tool_name}"))
}

fn extract_codex_mcp_tool_name_from_message(message: &str) -> Option<&str> {
    let marker = "run tool \"";
    let start = message.find(marker)? + marker.len();
    let tail = &message[start..];
    let end = tail.find('"')?;
    Some(&tail[..end])
}

fn codex_mcp_elicitation_preflight_response(
    orch: &Orchestrator,
    run_db: &Arc<LocalDb>,
    run_id: &str,
    params: &Value,
    id_value: &Value,
) -> Result<Option<Value>, String> {
    let Some(tool_name) = extract_codex_mcp_elicitation_cairn_tool_name(params) else {
        return Ok(None);
    };

    let session_id = run_backend_db(CODEX_BACKEND_NAME, {
        let db = run_db.clone();
        let run_id = run_id.to_string();
        async move {
            Ok::<_, String>(
                crate::mcp::handlers::permission::containment_grants::session_on(&db, &run_id)
                    .await,
            )
        }
    })
    .ok()
    .flatten();
    if codex_mcp_tool_is_allowed(orch, session_id.as_deref(), &tool_name) {
        log::info!(
            "Auto-accepting Codex MCP elicitation for already-allowed tool {}",
            tool_name
        );
        return Ok(Some(codex_mcp_elicitation_accept_payload()));
    }

    let tool_use_id = codex_mcp_elicitation_tool_use_id(id_value);
    let response =
        request_codex_permission(orch, run_db, run_id, &tool_use_id, &tool_name, params, true)?;
    Ok(Some(response))
}

/// Every agent holds exactly the three Cairn verbs; a tool the operator
/// allowed for this run's session ("Allow for Session") is approved too.
fn codex_mcp_tool_is_allowed(
    orch: &Orchestrator,
    session_id: Option<&str>,
    tool_name: &str,
) -> bool {
    CORE_VERBS.contains(&tool_name)
        || session_id.is_some_and(|session_id| {
            orch.containment_grants
                .session_holds_tool(session_id, tool_name)
        })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn handle_codex_approval_request(
    orch: &Orchestrator,
    run_db: &Arc<LocalDb>,
    run_id: &str,
    tool_name: &str,
    params: Value,
    client: &AppServerClient,
    id_value: &Value,
    allow_accept_for_session: bool,
) -> Result<(), String> {
    let item_id = params
        .get("itemId")
        .and_then(|v| v.as_str())
        .unwrap_or("codex-approval");
    let response = request_codex_permission(
        orch,
        run_db,
        run_id,
        item_id,
        tool_name,
        &params,
        allow_accept_for_session,
    )?;
    client.respond(id_value, response)
}

pub(super) fn handle_codex_mcp_server_elicitation_request(
    orch: &Orchestrator,
    run_db: &Arc<LocalDb>,
    run_id: &str,
    params: Value,
    client: &AppServerClient,
    id_value: &Value,
) -> Result<(), String> {
    if is_codex_mcp_tool_approval_elicitation(&params) {
        if let Some(response) =
            codex_mcp_elicitation_preflight_response(orch, run_db, run_id, &params, id_value)?
        {
            return client.respond(id_value, response);
        }
    }

    log::warn!(
        "Unsupported Codex MCP elicitation request from server={} mode={}; declining",
        params
            .get("serverName")
            .and_then(|v| v.as_str())
            .unwrap_or("<unknown>"),
        params
            .get("mode")
            .and_then(|v| v.as_str())
            .unwrap_or("<unknown>")
    );
    client.respond(id_value, codex_mcp_elicitation_decline_payload())
}

pub(super) fn decline_codex_native_file_change(
    client: &AppServerClient,
    id_value: &Value,
) -> Result<(), String> {
    client.respond(id_value, native_file_change_decline_payload())
}

fn native_edit_decline_message() -> &'static str {
    "Native Codex file edits and apply_patch are disabled in Cairn. Use mcp__cairn__write instead."
}

fn native_file_change_decline_payload() -> Value {
    serde_json::json!({
        "decision": "decline",
        "message": native_edit_decline_message()
    })
}

fn is_empty_object_schema(value: &Value) -> bool {
    value.as_object().is_some_and(|schema| {
        schema.get("type").and_then(|v| v.as_str()) == Some("object")
            && schema
                .get("properties")
                .and_then(|v| v.as_object())
                .is_some_and(serde_json::Map::is_empty)
    })
}

fn is_codex_mcp_tool_approval_elicitation(params: &Value) -> bool {
    if params.get("mode").and_then(|v| v.as_str()) != Some("form") {
        return false;
    }

    let is_tool_approval = params
        .get("_meta")
        .and_then(|v| v.as_object())
        .and_then(|meta| meta.get("codex_approval_kind"))
        .and_then(|v| v.as_str())
        == Some("mcp_tool_call");

    if !is_tool_approval {
        return false;
    }

    match params.get("requestedSchema") {
        None | Some(Value::Null) => true,
        Some(schema) => is_empty_object_schema(schema),
    }
}

fn codex_mcp_elicitation_decline_payload() -> Value {
    serde_json::json!({
        "action": "decline",
        "content": Value::Null,
        "_meta": Value::Null
    })
}

fn codex_mcp_elicitation_tool_use_id(id_value: &Value) -> String {
    let request_id = match id_value {
        Value::String(value) => value.clone(),
        Value::Number(value) => value.to_string(),
        Value::Bool(value) => value.to_string(),
        Value::Null => "null".to_string(),
        other => serde_json::to_string(other).unwrap_or_else(|_| "unknown".to_string()),
    };
    format!("codex-mcp-elicitation:{request_id}")
}

#[allow(clippy::too_many_arguments)]
fn request_codex_permission(
    orch: &Orchestrator,
    run_db: &Arc<LocalDb>,
    run_id: &str,
    tool_use_id: &str,
    tool_name: &str,
    tool_input: &Value,
    allow_accept_for_session: bool,
) -> Result<Value, String> {
    // Intrinsic prefixing (CAIRN-2210): inherit the owning run's scope so a team
    // codex permission_request routes back to the replica via routing_db_for_id.
    let request_id = cairn_common::ids::mint_child(run_id);
    let now = chrono::Utc::now().timestamp() as i32;
    let tool_input_json = serde_json::to_string(tool_input).unwrap_or_default();

    {
        let db = run_db.clone();
        let request_id_for_db = request_id.clone();
        let run_id_for_db = run_id.to_string();
        let tool_use_id_for_db = tool_use_id.to_string();
        let tool_name_for_db = tool_name.to_string();
        let tool_input_json_for_db = tool_input_json.clone();
        let current_turn_id = orch.process_state.get_current_turn_id(run_id);
        run_backend_db(CODEX_BACKEND_NAME, async move {
            db.write(|conn| {
                let request_id = request_id_for_db.clone();
                let run_id = run_id_for_db.clone();
                let tool_use_id = tool_use_id_for_db.clone();
                let tool_name = tool_name_for_db.clone();
                let tool_input_json = tool_input_json_for_db.clone();
                let current_turn_id = current_turn_id.clone();
                Box::pin(async move {
                    let job_id = {
                        let mut rows = conn
                            .query(
                                "SELECT job_id FROM runs WHERE id = ?1 LIMIT 1",
                                params![run_id.as_str()],
                            )
                            .await?;
                        match rows.next().await? {
                            Some(row) => row.opt_text(0)?,
                            None => None,
                        }
                    };

                    let uri_segment = if job_id.is_some() {
                        let mut count_rows = conn
                            .query(
                                "SELECT COUNT(*) FROM permission_requests pr \
                                 JOIN runs r ON pr.run_id = r.id \
                                 WHERE r.job_id = (SELECT job_id FROM runs WHERE id = ?1)",
                                params![run_id.as_str()],
                            )
                            .await?;
                        let ordinal = count_rows
                            .next()
                            .await?
                            .and_then(|row| row.i64(0).ok())
                            .unwrap_or(0)
                            + 1;
                        Some(format!("perm-{}", ordinal))
                    } else {
                        None
                    };

                    conn.execute(
                        "INSERT INTO permission_requests(
                             id, run_id, job_id, tool_use_id, tool_name, tool_input,
                             status, created_at, turn_id, uri_segment
                         )
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'pending', ?7, ?8, ?9)",
                        params![
                            request_id.as_str(),
                            run_id.as_str(),
                            job_id.as_deref(),
                            tool_use_id.as_str(),
                            tool_name.as_str(),
                            tool_input_json.as_str(),
                            now,
                            current_turn_id.as_deref(),
                            uri_segment.as_deref()
                        ],
                    )
                    .await?;
                    let _ = cairn_db::stored_status::notifications::permission_filed(
                        conn,
                        &request_id,
                        job_id.as_deref(),
                        i64::from(now),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .map_err(|e| format!("Failed to store Codex approval request: {}", e))
        })?;
    }

    let _ = orch.services.emitter.emit(
        "permission-request",
        serde_json::json!({
            "requestId": request_id,
            "runId": run_id,
            "toolUseId": tool_use_id,
            "toolName": tool_name,
            "input": tool_input,
        }),
    );
    let change = run_backend_db(CODEX_BACKEND_NAME, {
        let db = run_db.clone();
        let request_id = request_id.clone();
        async move {
            Ok::<_, String>(
                crate::notify::permission_request_db_change_for_id(&db, &request_id, "insert")
                    .await,
            )
        }
    });
    if let Ok(change) = change {
        let _ = orch.services.emitter.emit("db-change", change);
    }

    let mut rx = orch.permission_responses.subscribe();

    loop {
        match rx.try_recv() {
            Ok((resp_request_id, response_json)) => {
                if resp_request_id != request_id {
                    continue;
                }

                let mut parsed: Value = serde_json::from_str(&response_json)
                    .map_err(|e| format!("Invalid permission response payload: {}", e))?;
                if !allow_accept_for_session
                    && parsed.get("decision").and_then(|v| v.as_str()) == Some("acceptForSession")
                {
                    parsed["decision"] = serde_json::json!("accept");
                }
                return Ok(parsed);
            }
            Err(tokio::sync::broadcast::error::TryRecvError::Empty) => {
                thread::sleep(Duration::from_millis(100));
            }
            Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_)) => continue,
            Err(tokio::sync::broadcast::error::TryRecvError::Closed) => {
                return Err("Permission response channel closed".to_string());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mcp::handlers::permission::containment_grants::session_for_run;
    use crate::mcp::handlers::permission::testing::{
        desktop_approval, seed_allow_all_permission, seed_two_sessions, test_orchestrator,
    };
    use crate::mcp::handlers::permission::{
        resolve_permission_request, PermissionAnswer, PermissionDecision, PermissionScope,
    };

    /// A tool the operator allowed for one session is auto-accepted for that
    /// session's runs only.
    #[tokio::test]
    async fn a_tool_allowed_for_one_session_is_not_allowed_for_another() {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        seed_two_sessions(&orch).await;
        let tool = "mcp__deploy__ship";
        orch.db
            .local
            .execute(
                "UPDATE permission_requests SET tool_name = ?1 WHERE id = 'perm-request-1'",
                (tool.to_string(),),
            )
            .await
            .unwrap();

        resolve_permission_request(
            &orch,
            "perm-request-1",
            PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval())
                .with_containment_scope(PermissionScope::Session),
        )
        .await
        .expect("the operator allows the tool for session A");

        let session_a = session_for_run(&orch, "run-1").await;
        let session_b = session_for_run(&orch, "run-parent").await;
        assert!(
            codex_mcp_tool_is_allowed(&orch, session_a.as_deref(), tool),
            "session A reuses its own grant"
        );
        assert!(
            !codex_mcp_tool_is_allowed(&orch, session_b.as_deref(), tool),
            "session B must not be answered by session A's grant"
        );
        assert!(
            !codex_mcp_tool_is_allowed(&orch, None, tool),
            "a run with no session holds nothing"
        );
    }
}
