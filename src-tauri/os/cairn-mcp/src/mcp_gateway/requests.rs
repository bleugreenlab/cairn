use std::time::Duration;

use rmcp::model::{
    CacheScope, CallToolRequest, CallToolRequestParams, CallToolResponse, CallToolResult,
    ClientRequest, ContentBlock, ErrorCode, PaginatedRequestParams, ResourceContents, ServerResult,
    TaskPayload,
};
use rmcp::service::{PeerRequestOptions, RequestHandle, ServiceError};
use rmcp::RoleClient;
use tokio::time::timeout;

use cairn_common::read::ImageBlock;
use cairn_config::mcp_tools::{McpToolCatalog, McpToolDef};
use cairn_core::internal::gateway::{
    McpCallOutcome, McpProgress, McpProgressSink, McpResourceDef, McpResourceTemplateDef,
    McpTaskOutcome, McpToolCallResult,
};

use super::handshake::{Conn, MCP_TIMEOUT};

const ABANDONED_CALL_REASON: &str = "the caller stopped waiting for this tool call";

// WHY: rmcp sends `notifications/cancelled` only from its own timeout; a request future
// dropped from outside just stops listening.
struct CancelOnDrop(Option<RequestHandle<RoleClient>>);

impl CancelOnDrop {
    async fn response(mut self) -> Result<ServerResult, ServiceError> {
        let Some(handle) = self.0.as_mut() else {
            return Err(ServiceError::TransportClosed);
        };
        let answered = (&mut handle.rx).await;
        self.0 = None;
        answered.map_err(|_| ServiceError::TransportClosed)?
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        let Some(handle) = self.0.take() else {
            return;
        };
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            cairn_common::task::spawn_on(&runtime, async move {
                let _ = handle.cancel(Some(ABANDONED_CALL_REASON.to_string())).await;
            });
        }
    }
}

pub(super) async fn call_tool_cancellable(
    conn: &Conn,
    params: CallToolRequestParams,
    progress: Option<&McpProgressSink>,
) -> Result<CallToolResponse, ServiceError> {
    use futures_util::StreamExt;

    let handle = conn
        .peer()
        .send_cancellable_request(
            ClientRequest::CallToolRequest(CallToolRequest::new(params)),
            PeerRequestOptions::no_options(),
        )
        .await?;
    let mut reports = match progress {
        Some(_) => Some(
            conn.service()
                .progress
                .subscribe(handle.progress_token.clone())
                .await,
        ),
        None => None,
    };
    let response = CancelOnDrop(Some(handle)).response();
    tokio::pin!(response);
    let answered = loop {
        let next_report = async {
            match reports.as_mut() {
                Some(reports) => reports.next().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            answered = &mut response => break answered,
            Some(report) = next_report => {
                if let Some(sink) = progress {
                    sink(McpProgress::from_server(
                        report.progress,
                        report.total,
                        report.message.as_deref(),
                    ));
                }
            }
        }
    };
    match answered? {
        ServerResult::CallToolResult(result) => Ok(CallToolResponse::Complete(result)),
        ServerResult::InputRequiredResult(result) => Ok(CallToolResponse::InputRequired(result)),
        ServerResult::CreateTaskResult(result) => Ok(CallToolResponse::Task(result)),
        _ => Err(ServiceError::UnexpectedResponse),
    }
}

pub(super) fn render_tool_content(content: &[ContentBlock]) -> McpToolCallResult {
    let mut parts: Vec<String> = Vec::new();
    let mut images: Vec<(usize, ImageBlock)> = Vec::new();
    let mut links: Vec<McpResourceDef> = Vec::new();
    for item in content {
        match item {
            ContentBlock::Text(t) => parts.push(t.text.clone()),
            ContentBlock::Image(img) => images.push((
                parts.len(),
                ImageBlock::inline(img.mime_type.clone(), img.data.clone()),
            )),
            ContentBlock::Audio(_) => parts.push("[audio content omitted]".to_string()),
            ContentBlock::Resource(r) => match &r.resource {
                ResourceContents::TextResourceContents { text, .. } => parts.push(text.clone()),
                ResourceContents::BlobResourceContents { uri, .. } => {
                    parts.push(format!("[binary resource {uri} omitted]"))
                }
                _ => parts.push("[unsupported resource omitted]".to_string()),
            },
            ContentBlock::ResourceLink(resource) => {
                let link = resource_def(resource);
                parts.push(link.render_link());
                links.push(link);
            }
            _ => parts.push("[unsupported content omitted]".to_string()),
        }
    }
    let mut starts = Vec::with_capacity(parts.len());
    let mut offset = 0;
    for part in &parts {
        starts.push(offset);
        offset += part.len() + 1;
    }
    McpToolCallResult {
        text: parts.join("\n"),
        images: images
            .into_iter()
            .map(|(preceding, image)| match starts.get(preceding) {
                Some(&at) => image.placed_at(at),
                None => image,
            })
            .collect(),
        links,
    }
}

pub(super) fn resource_def(resource: &rmcp::model::Resource) -> McpResourceDef {
    McpResourceDef {
        uri: resource.uri.clone(),
        name: Some(resource.name.clone()).filter(|name| !name.is_empty()),
        title: resource.title.clone(),
        description: resource.description.clone(),
        mime_type: resource.mime_type.clone(),
        size: resource.size,
        uri_truncated: false,
    }
    .bounded()
}

pub(super) fn resource_template_def(
    template: &rmcp::model::ResourceTemplate,
) -> McpResourceTemplateDef {
    McpResourceTemplateDef {
        uri_template: template.uri_template.clone(),
        name: Some(template.name.clone()).filter(|name| !name.is_empty()),
        title: template.title.clone(),
        description: template.description.clone(),
        mime_type: template.mime_type.clone(),
        uri_truncated: false,
    }
    .bounded()
}

pub(super) fn declares_resources(conn: &Conn) -> bool {
    conn.peer_info()
        .is_some_and(|peer| peer.capabilities.resources.is_some())
}

pub(super) async fn list_optional<T>(
    conn: &Conn,
    server: &str,
    method: &str,
    listing: impl std::future::Future<Output = Result<Vec<T>, ServiceError>>,
) -> Result<Vec<T>, String> {
    let failure = match timeout(MCP_TIMEOUT, listing).await {
        Ok(Ok(listed)) => return Ok(listed),
        Ok(Err(ServiceError::McpError(error))) if error.code == ErrorCode::METHOD_NOT_FOUND => {
            return Ok(Vec::new())
        }
        Ok(Err(error)) => format!("MCP server '{server}' {method} failed: {error}"),
        Err(_) => format!("Timed out waiting for {method} from MCP server '{server}'"),
    };
    if declares_resources(conn) {
        Err(failure)
    } else {
        Ok(Vec::new())
    }
}

pub(super) fn render_resource_contents(contents: &[ResourceContents]) -> String {
    let mut parts: Vec<String> = Vec::new();
    for c in contents {
        match c {
            ResourceContents::TextResourceContents { text, .. } => parts.push(text.clone()),
            ResourceContents::BlobResourceContents { uri, mime_type, .. } => parts.push(format!(
                "[binary resource {uri}{} omitted]",
                mime_type
                    .as_deref()
                    .map(|m| format!(" ({m})"))
                    .unwrap_or_default()
            )),
            _ => parts.push("[unsupported resource omitted]".to_string()),
        }
    }
    parts.join("\n")
}

pub(super) async fn list_tools_from(conn: &Conn, server: &str) -> Result<McpToolCatalog, String> {
    let mut tools = Vec::new();
    let mut cursor = None;
    let mut ttl_ms: Option<u64> = None;
    let mut cache_scope = None;
    loop {
        let page = timeout(
            MCP_TIMEOUT,
            conn.list_tools(Some(PaginatedRequestParams::default().with_cursor(cursor))),
        )
        .await
        .map_err(|_| format!("Timed out listing tools from MCP server '{server}'"))?
        .map_err(|e| format!("Failed to list tools from MCP server '{server}': {e}"))?;
        ttl_ms = match (ttl_ms, page.ttl_ms) {
            (Some(current), Some(page_ttl)) => Some(current.min(page_ttl)),
            (current, page_ttl) => current.or(page_ttl),
        };
        if page.cache_scope == Some(CacheScope::Private) {
            cache_scope = Some("private".to_string());
        } else if page.cache_scope == Some(CacheScope::Public) && cache_scope.is_none() {
            cache_scope = Some("public".to_string());
        }
        tools.extend(page.tools.into_iter().map(|t| McpToolDef {
            name: t.name.to_string(),
            description: t.description.map(|d| d.to_string()),
            input_schema: serde_json::Value::Object((*t.input_schema).clone()),
        }));
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    Ok(McpToolCatalog {
        protocol_version: conn
            .peer_info()
            .map(|peer| peer.protocol_version.to_string()),
        tools,
        ttl_ms,
        cache_scope,
    })
}

pub(super) async fn call_tool_from(
    conn: &Conn,
    server: &str,
    tool: &str,
    args: serde_json::Value,
    call_timeout: Duration,
    progress: Option<&McpProgressSink>,
) -> Result<McpCallOutcome, String> {
    let arguments = match args {
        serde_json::Value::Object(map) => Some(map),
        serde_json::Value::Null => None,
        _ => None,
    };
    let params = arguments
        .map(|args| CallToolRequestParams::new(tool.to_string()).with_arguments(args))
        .unwrap_or_else(|| CallToolRequestParams::new(tool.to_string()));
    match timeout(call_timeout, call_tool_cancellable(conn, params, progress)).await {
        Err(_) => Err(format!(
            "Timed out calling '{server}/{tool}' after {call_timeout:?}; the server was told to cancel it"
        )),
        Ok(Ok(CallToolResponse::Complete(result))) => {
            let rendered = render_tool_content(&result.content);
            if result.is_error.unwrap_or(false) {
                Err(if rendered.text.is_empty() {
                    format!("MCP tool '{server}/{tool}' returned an error")
                } else {
                    rendered.text
                })
            } else {
                Ok(McpCallOutcome::Complete(rendered))
            }
        }
        Ok(Ok(CallToolResponse::InputRequired(result))) => Ok(McpCallOutcome::InputRequired {
            input_requests: serde_json::to_value(result.input_requests.unwrap_or_default())
                .map_err(|error| error.to_string())?,
            request_state: result.request_state,
        }),
        Ok(Ok(CallToolResponse::Task(result))) => Ok(McpCallOutcome::Task {
            task_id: result.task.task_id,
            poll_interval_ms: result.task.poll_interval_ms,
            ttl_ms: result.task.ttl_ms,
        }),
        Ok(Ok(_)) => Err("MCP server returned an unsupported tools/call outcome".to_string()),
        Ok(Err(error)) => Err(format!(
            "MCP server '{server}' tools/call '{tool}' failed: {error}"
        )),
    }
}

pub(super) fn decode_task_payload(
    task_id: &str,
    poll_interval_ms: Option<u64>,
    payload: TaskPayload,
) -> Result<McpTaskOutcome, String> {
    match payload {
        TaskPayload::Working => Ok(McpTaskOutcome::Working { poll_interval_ms }),
        TaskPayload::InputRequired { input_requests } => Ok(McpTaskOutcome::InputRequired {
            input_requests: serde_json::to_value(input_requests)
                .map_err(|error| error.to_string())?,
        }),
        TaskPayload::Completed { result } => {
            let result: CallToolResult = serde_json::from_value(serde_json::Value::Object(result))
                .map_err(|error| {
                    format!("MCP task '{task_id}' returned an invalid tool result: {error}")
                })?;
            let rendered = render_tool_content(&result.content);
            if result.is_error.unwrap_or(false) {
                Ok(McpTaskOutcome::Failed {
                    message: rendered.text,
                })
            } else {
                Ok(McpTaskOutcome::Complete(rendered))
            }
        }
        TaskPayload::Failed { error } => Ok(McpTaskOutcome::Failed {
            message: serde_json::Value::Object(error).to_string(),
        }),
        TaskPayload::Cancelled => Ok(McpTaskOutcome::Cancelled),
        _ => Err(format!(
            "MCP task '{task_id}' returned an unsupported status"
        )),
    }
}

pub(super) fn decode_task_input_responses(
    input_responses: serde_json::Value,
) -> Result<rmcp::model::InputResponses, String> {
    serde_json::from_value(input_responses)
        .map_err(|error| format!("invalid MCP task input responses: {error}"))
}
