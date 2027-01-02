use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, GetTaskParams, ProtocolVersion,
    ReadResourceRequestParams, RequestMetaObject, UpdateTaskParams,
};
use rmcp::service::ServiceError;
use tokio::time::timeout;

use cairn_config::mcp_tools::McpToolCatalog;
use cairn_core::config::mcp_servers::McpServerConfig;
use cairn_core::internal::gateway::{
    McpCallOutcome, McpConnectionState, McpConnectionStatus, McpGateway, McpLastRun,
    McpProgressSink, McpResourceDef, McpResourceTemplateDef, McpTaskOutcome,
};
use cairn_core::security::BrokeredMcpConfig;
use cairn_fleet::project_services::machine::PlacedFacade;

use super::connect::{connect, connect_placed, LaunchListener, NeedsAuthListener, StdioHost};
use super::handshake::{request_unauthorized, MCP_TIMEOUT};
use super::requests::{
    call_tool_cancellable, call_tool_from, declares_resources, decode_task_input_responses,
    decode_task_payload, list_optional, list_tools_from, render_resource_contents,
    render_tool_content, resource_def, resource_template_def,
};
use super::slots::{lock_connected, Opened, PoolKey, Slot};

pub struct RmcpGateway {
    stdio_host: Arc<dyn StdioHost>,
    pub(super) slots: Mutex<HashMap<PoolKey, Slot>>,
    needs_auth: NeedsAuthListener,
    launches: LaunchListener,
    last_machines: Mutex<HashMap<String, String>>,
}

impl RmcpGateway {
    pub fn new(stdio_host: Arc<dyn StdioHost>) -> Self {
        Self {
            stdio_host,
            slots: Mutex::default(),
            needs_auth: Arc::new(|_| {}),
            launches: Arc::new(|_, _, _| {}),
            last_machines: Mutex::default(),
        }
    }

    pub fn announcing_needs_auth(mut self, listener: NeedsAuthListener) -> Self {
        self.needs_auth = listener;
        self
    }

    pub fn recording_launches(mut self, listener: LaunchListener) -> Self {
        self.launches = listener;
        self
    }

    async fn open(
        &self,
        server: &str,
        config: &BrokeredMcpConfig,
        session: Option<&str>,
    ) -> Result<Opened, String> {
        let placed = |machine: &str| {
            self.last_machines
                .lock()
                .unwrap()
                .insert(server.to_string(), machine.to_string());
        };
        connect(
            server,
            config,
            self.stdio_host.as_ref(),
            &self.needs_auth,
            &self.launches,
            &placed,
            session,
        )
        .await
    }

    pub(super) fn slot_for(&self, session_key: &str, server: &str) -> Slot {
        self.slot_for_key(PoolKey::Session {
            session: session_key.to_string(),
            server: server.to_string(),
        })
    }

    fn existing_slot(&self, session_key: &str, server: &str) -> Option<Slot> {
        self.slots
            .lock()
            .unwrap()
            .get(&PoolKey::Session {
                session: session_key.to_string(),
                server: server.to_string(),
            })
            .cloned()
    }

    pub(super) fn placed_slot_for(&self, key: &str) -> Slot {
        self.slot_for_key(PoolKey::Placed(key.to_string()))
    }

    fn slot_for_key(&self, key: PoolKey) -> Slot {
        let mut slots = self.slots.lock().unwrap();
        slots.entry(key).or_default().clone()
    }
}

#[async_trait]
impl McpGateway for RmcpGateway {
    async fn list_placed_tools(
        &self,
        facade: Arc<dyn PlacedFacade>,
    ) -> Result<McpToolCatalog, String> {
        let key = facade.key().to_string();
        let guard =
            lock_connected(&self.placed_slot_for(&key), &key, connect_placed(facade)).await?;
        list_tools_from(guard.as_ref().unwrap(), &key).await
    }

    async fn call_placed_tool_once(
        &self,
        facade: Arc<dyn PlacedFacade>,
        tool: &str,
        args: serde_json::Value,
        timeout_ms: Option<u32>,
        progress: Option<McpProgressSink>,
    ) -> Result<McpCallOutcome, String> {
        let key = facade.key().to_string();
        let guard =
            lock_connected(&self.placed_slot_for(&key), &key, connect_placed(facade)).await?;
        let call_timeout = timeout_ms
            .map(|ms| Duration::from_millis(ms as u64))
            .unwrap_or(MCP_TIMEOUT);
        call_tool_from(
            guard.as_ref().unwrap(),
            &key,
            tool,
            args,
            call_timeout,
            progress.as_ref(),
        )
        .await
    }

    async fn close_placed(&self, key: &str) {
        let slot = self
            .slots
            .lock()
            .unwrap()
            .remove(&PoolKey::Placed(key.to_string()));
        if let Some(slot) = slot {
            let mut conn = slot.conn.lock().await;
            slot.discard(&mut conn).await;
        }
    }

    async fn list_tools(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
    ) -> Result<McpToolCatalog, String> {
        let guard = lock_connected(
            &self.slot_for(session_key, server),
            server,
            self.open(server, config, Some(session_key)),
        )
        .await?;
        list_tools_from(guard.as_ref().unwrap(), server).await
    }

    async fn list_tools_fresh(
        &self,
        server: &str,
        config: &BrokeredMcpConfig,
    ) -> Result<McpToolCatalog, String> {
        let conn = self.open(server, config, None).await?.conn;
        let catalog = list_tools_from(&conn, server).await;
        let _ = conn.cancel().await;
        catalog
    }

    fn catalog_capture_protocols(&self) -> Vec<String> {
        ProtocolVersion::KNOWN_VERSIONS
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    async fn list_resources(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
    ) -> Result<Vec<McpResourceDef>, String> {
        let guard = lock_connected(
            &self.slot_for(session_key, server),
            server,
            self.open(server, config, Some(session_key)),
        )
        .await?;
        let conn = guard.as_ref().unwrap();
        let resources =
            list_optional(conn, server, "resources/list", conn.list_all_resources()).await?;
        Ok(resources.iter().map(resource_def).collect())
    }

    async fn list_resource_templates(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
    ) -> Result<Vec<McpResourceTemplateDef>, String> {
        let guard = lock_connected(
            &self.slot_for(session_key, server),
            server,
            self.open(server, config, Some(session_key)),
        )
        .await?;
        let conn = guard.as_ref().unwrap();
        if !declares_resources(conn) {
            return Ok(Vec::new());
        }
        let templates = list_optional(
            conn,
            server,
            "resources/templates/list",
            conn.list_all_resource_templates(),
        )
        .await?;
        Ok(templates.iter().map(resource_template_def).collect())
    }

    async fn read_resource(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
        uri: &str,
    ) -> Result<String, String> {
        let guard = lock_connected(
            &self.slot_for(session_key, server),
            server,
            self.open(server, config, Some(session_key)),
        )
        .await?;
        let conn = guard.as_ref().unwrap();
        let result = timeout(
            MCP_TIMEOUT,
            conn.read_resource(ReadResourceRequestParams::new(uri)),
        )
        .await
        .map_err(|_| format!("Timed out reading {uri} from MCP server '{server}'"))?
        .map_err(|e| format!("MCP server '{server}' resources/read failed: {e}"))?;
        Ok(render_resource_contents(&result.contents))
    }

    async fn call_tool_once(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
        tool: &str,
        args: serde_json::Value,
        input_responses: Option<serde_json::Value>,
        request_state: Option<String>,
        timeout_ms: Option<u32>,
        operation_id: Option<&str>,
        progress: Option<McpProgressSink>,
    ) -> Result<McpCallOutcome, String> {
        let call_timeout = timeout_ms
            .map(|ms| Duration::from_millis(ms as u64))
            .unwrap_or(MCP_TIMEOUT);

        let arguments = match args {
            serde_json::Value::Object(map) => Some(map),
            serde_json::Value::Null => None,
            _ => None,
        };

        let slot = self.slot_for(session_key, server);
        // WHY: a call refused with `401` never ran, so this one resend cannot repeat an effect.
        let mut attempt = 0u8;
        loop {
            let mut guard =
                lock_connected(&slot, server, self.open(server, config, Some(session_key))).await?;
            let conn = guard.as_ref().unwrap();
            let mut params = arguments
                .clone()
                .map(|args| CallToolRequestParams::new(tool.to_string()).with_arguments(args))
                .unwrap_or_else(|| CallToolRequestParams::new(tool.to_string()));
            params.input_responses = input_responses
                .clone()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|error| format!("invalid MCP input responses: {error}"))?;
            params.request_state = request_state.clone();
            if let Some(operation_id) = operation_id {
                let mut meta = RequestMetaObject::new();
                meta.insert(
                    "io.cairn/idempotencyKey".to_string(),
                    serde_json::Value::String(operation_id.to_string()),
                );
                params.meta = Some(meta);
            }
            let result = timeout(
                call_timeout,
                call_tool_cancellable(conn, params, progress.as_ref()),
            )
            .await;
            match result {
                Err(_) => {
                    return Err(format!(
                        "Timed out calling '{server}/{tool}' after {call_timeout:?}; the server was told to cancel it"
                    ))
                }
                Ok(Ok(CallToolResponse::Complete(result))) => {
                    let rendered = render_tool_content(&result.content);
                    return if result.is_error.unwrap_or(false) {
                        Err(if rendered.text.is_empty() {
                            format!("MCP tool '{server}/{tool}' returned an error")
                        } else {
                            rendered.text
                        })
                    } else {
                        Ok(McpCallOutcome::Complete(rendered))
                    };
                }
                Ok(Ok(CallToolResponse::InputRequired(result))) => {
                    return Ok(McpCallOutcome::InputRequired {
                        input_requests: serde_json::to_value(
                            result.input_requests.unwrap_or_default(),
                        )
                        .map_err(|error| error.to_string())?,
                        request_state: result.request_state,
                    });
                }
                Ok(Ok(CallToolResponse::Task(result))) => {
                    return Ok(McpCallOutcome::Task {
                        task_id: result.task.task_id,
                        poll_interval_ms: result.task.poll_interval_ms,
                        ttl_ms: result.task.ttl_ms,
                    });
                }
                Ok(Ok(_)) => {
                    return Err("MCP server returned an unsupported tools/call outcome".to_string())
                }
                Ok(Err(e)) => {
                    if attempt == 0 && request_unauthorized(&e) {
                        slot.discard(&mut guard).await;
                        drop(guard);
                        attempt += 1;
                        continue;
                    }
                    let ended = if conn.is_transport_closed()
                        || matches!(e, ServiceError::TransportClosed)
                    {
                        slot.process_end().await.unwrap_or_default()
                    } else {
                        String::new()
                    };
                    return Err(format!(
                        "MCP server '{server}' tools/call '{tool}' failed: {e}{ended}"
                    ));
                }
            }
        }
    }

    async fn get_task(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
        task_id: &str,
    ) -> Result<McpTaskOutcome, String> {
        let guard = lock_connected(
            &self.slot_for(session_key, server),
            server,
            self.open(server, config, Some(session_key)),
        )
        .await?;
        let result = timeout(
            MCP_TIMEOUT,
            guard
                .as_ref()
                .unwrap()
                .get_task(GetTaskParams::new(task_id)),
        )
        .await
        .map_err(|_| format!("Timed out polling MCP task '{task_id}'"))?
        .map_err(|error| format!("MCP task '{task_id}' was lost: {error}"))?;
        decode_task_payload(
            task_id,
            result.task.task.poll_interval_ms,
            result.task.payload,
        )
    }

    async fn update_task(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
        task_id: &str,
        input_responses: serde_json::Value,
        operation_id: Option<&str>,
    ) -> Result<(), String> {
        let responses = decode_task_input_responses(input_responses)?;
        let guard = lock_connected(
            &self.slot_for(session_key, server),
            server,
            self.open(server, config, Some(session_key)),
        )
        .await?;
        let mut params = UpdateTaskParams::new(task_id, responses);
        if let Some(operation_id) = operation_id {
            let mut meta = RequestMetaObject::new();
            meta.insert(
                "io.cairn/idempotencyKey".to_string(),
                serde_json::Value::String(operation_id.to_string()),
            );
            params.meta = Some(meta);
        }
        timeout(MCP_TIMEOUT, guard.as_ref().unwrap().update_task(params))
            .await
            .map_err(|_| format!("Timed out updating MCP task '{task_id}'"))?
            .map_err(|error| format!("Failed to update MCP task '{task_id}': {error}"))
    }

    fn connection_status(&self, session_key: &str, server: &str) -> Option<McpConnectionStatus> {
        Some(match self.existing_slot(session_key, server) {
            Some(slot) => slot.status(),
            None => McpConnectionStatus {
                state: McpConnectionState::NotConnected,
                last_exit: None,
                machine: None,
            },
        })
    }

    fn last_run(&self, server: &str, config: &McpServerConfig) -> Option<McpLastRun> {
        if config.transport != "stdio" {
            return None;
        }
        if let Some(machine) = self.last_machines.lock().unwrap().get(server) {
            return Some(McpLastRun::On(machine.clone()));
        }
        let placed = config.executor.is_some() || !self.stdio_host.may_start_in_own_account();
        placed.then_some(McpLastRun::NotSinceStart)
    }

    async fn restart_connection(&self, session_key: &str, server: &str) -> Result<bool, String> {
        Ok(self
            .existing_slot(session_key, server)
            .is_some_and(|slot| slot.restart()))
    }

    async fn close_session(&self, session_key: &str) {
        let slots: Vec<Slot> = {
            let mut map = self.slots.lock().unwrap();
            let keys: Vec<PoolKey> = map
                .keys()
                .filter(
                    |key| matches!(key, PoolKey::Session { session, .. } if session == session_key),
                )
                .cloned()
                .collect();
            keys.iter().filter_map(|k| map.remove(k)).collect()
        };
        for slot in slots {
            let mut conn = slot.conn.lock().await;
            slot.discard(&mut conn).await;
        }
    }
}
