use async_trait::async_trait;
use cairn_common::read::ImageBlock;
use cairn_config::mcp_tools::McpToolCatalog;
use cairn_fleet::project_services::machine::PlacedFacade;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use crate::config::mcp_servers::McpServerConfig;
use crate::security::BrokeredMcpConfig;

#[doc(hidden)]
pub mod untrusted;

pub const DEFAULT_MCP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

// WHY: held longer than shown so the credential scrub sees a credential whole before
// the display cut can split it.
const MAX_PROGRESS_MESSAGE_CHARS: usize = 1024;

const MAX_PROGRESS_LINE_CHARS: usize = 200;

#[derive(Debug, Clone, PartialEq)]
pub struct McpProgress {
    progress: f64,
    total: Option<f64>,
    message: Option<String>,
}

impl McpProgress {
    pub fn from_server(progress: f64, total: Option<f64>, message: Option<&str>) -> Self {
        let shown = |value: f64| (value.is_finite() && value >= 0.0).then_some(value);
        let message = message
            .map(|raw| {
                capped(
                    cairn_common::mcp_address::single_line(raw),
                    MAX_PROGRESS_MESSAGE_CHARS,
                )
            })
            .filter(|line| !line.is_empty());
        Self {
            progress: shown(progress).unwrap_or(0.0),
            total: total.and_then(shown).filter(|total| *total > 0.0),
            message,
        }
    }

    pub fn message(&self) -> Option<&str> {
        self.message.as_deref()
    }

    pub fn with_message(self, message: Option<&str>) -> Self {
        Self::from_server(self.progress, self.total, message)
    }

    pub fn line(&self) -> Option<String> {
        let fraction = self
            .total
            .map(|total| format!("{}/{}", count(self.progress), count(total)));
        let message = self
            .message
            .clone()
            .map(|message| capped(message, MAX_PROGRESS_LINE_CHARS));
        match (message.as_deref(), fraction) {
            (Some(message), Some(fraction)) => Some(format!("{message} ({fraction})")),
            (Some(message), None) => Some(message.to_string()),
            (None, Some(fraction)) => Some(fraction),
            (None, None) => None,
        }
    }
}

fn capped(text: String, max: usize) -> String {
    if text.chars().count() <= max {
        return text;
    }
    let mut kept: String = text.chars().take(max).collect();
    kept.push('…');
    kept
}

fn count(value: f64) -> String {
    if value.fract() == 0.0 && value < 1e15 {
        format!("{}", value as u64)
    } else {
        format!("{value:.1}")
    }
}

pub type McpProgressSink = Arc<dyn Fn(McpProgress) + Send + Sync>;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct McpToolCallResult {
    pub text: String,
    pub images: Vec<ImageBlock>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub links: Vec<McpResourceDef>,
}

impl McpToolCallResult {
    pub fn from_text(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            ..Self::default()
        }
    }
}

// WHY: intermediate outcomes are serializable because core persists them before
// yielding the agent turn, and a later host continues without an rmcp value.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum McpCallOutcome {
    Complete(McpToolCallResult),
    InputRequired {
        input_requests: serde_json::Value,
        request_state: Option<String>,
    },
    Task {
        task_id: String,
        poll_interval_ms: Option<u64>,
        ttl_ms: Option<u64>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum McpTaskOutcome {
    Working { poll_interval_ms: Option<u64> },
    InputRequired { input_requests: serde_json::Value },
    Complete(McpToolCallResult),
    Failed { message: String },
    Cancelled,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpResourceDef {
    pub uri: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    // WHY: declared by the server, never measured: nothing on this path reads the payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    // WHY: a truncated URI is a different address, so nothing may present it as a
    // retrieval address (see is_retrievable).
    #[serde(default, skip_serializing_if = "is_false")]
    pub uri_truncated: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpResourceTemplateDef {
    pub uri_template: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub uri_truncated: bool,
}

#[doc(hidden)]
pub const MAX_RESOURCE_URI_CHARS: usize = 8192;
#[doc(hidden)]
pub const MAX_RESOURCE_LABEL_CHARS: usize = 256;
#[doc(hidden)]
pub const MAX_RESOURCE_DESCRIPTION_CHARS: usize = 1024;

fn is_false(value: &bool) -> bool {
    !*value
}

fn clamp(value: &mut String, max: usize) {
    if value.chars().count() > max {
        let kept: String = value.chars().take(max).collect();
        *value = format!("{kept}…[truncated]");
    }
}

fn clamp_opt(value: &mut Option<String>, max: usize) {
    if let Some(value) = value {
        clamp(value, max);
    }
}

fn push_field(out: &mut String, label: &str, value: Option<&str>) {
    if let Some(value) = value.map(str::trim).filter(|value| !value.is_empty()) {
        out.push_str(&format!("\n  {label}: {value}"));
    }
}

fn clamp_uri(uri: &mut String, truncated: &mut bool) {
    if uri.chars().count() > MAX_RESOURCE_URI_CHARS {
        clamp(uri, MAX_RESOURCE_URI_CHARS);
        *truncated = true;
    }
}

impl McpResourceTemplateDef {
    pub fn bounded(mut self) -> Self {
        clamp_uri(&mut self.uri_template, &mut self.uri_truncated);
        clamp_opt(&mut self.name, MAX_RESOURCE_LABEL_CHARS);
        clamp_opt(&mut self.title, MAX_RESOURCE_LABEL_CHARS);
        clamp_opt(&mut self.mime_type, MAX_RESOURCE_LABEL_CHARS);
        clamp_opt(&mut self.description, MAX_RESOURCE_DESCRIPTION_CHARS);
        self
    }

    pub fn read_address(&self, server: &str) -> Option<String> {
        (!self.uri_truncated)
            .then(|| cairn_common::mcp_address::template_read_address(server, &self.uri_template))
            .flatten()
    }
}

impl McpResourceDef {
    pub fn is_retrievable(&self) -> bool {
        !self.uri_truncated
    }

    pub fn read_address(&self, server: &str) -> Option<String> {
        self.is_retrievable()
            .then(|| cairn_common::mcp_address::read_address(server, &self.uri))
            .flatten()
    }

    pub fn bounded(mut self) -> Self {
        clamp_uri(&mut self.uri, &mut self.uri_truncated);
        clamp_opt(&mut self.name, MAX_RESOURCE_LABEL_CHARS);
        clamp_opt(&mut self.title, MAX_RESOURCE_LABEL_CHARS);
        clamp_opt(&mut self.mime_type, MAX_RESOURCE_LABEL_CHARS);
        clamp_opt(&mut self.description, MAX_RESOURCE_DESCRIPTION_CHARS);
        self
    }

    pub fn render_link(&self) -> String {
        let mut out = if self.uri_truncated {
            format!(
                "[linked resource — address too long to carry, not retrievable] {}",
                self.uri
            )
        } else {
            format!("[linked resource] {}", self.uri)
        };
        push_field(&mut out, "name", self.name.as_deref());
        push_field(&mut out, "title", self.title.as_deref());
        push_field(&mut out, "type", self.mime_type.as_deref());
        if let Some(size) = self.size {
            push_field(&mut out, "size", Some(&format!("{size} bytes")));
        }
        push_field(&mut out, "description", self.description.as_deref());
        out
    }
}

#[doc(hidden)]
pub const MAX_LINK_ADDRESSES: usize = 20;

pub fn append_link_affordance(mut body: String, links: &[McpResourceDef], server: &str) -> String {
    if links.is_empty() {
        return body;
    }
    let addressable: Vec<String> = links
        .iter()
        .filter_map(|link| link.read_address(server))
        .collect();
    let withheld = links.len() - addressable.len();
    if !body.is_empty() {
        body.push('\n');
    }
    body.push_str("\nLinked resources (references only — nothing was fetched):");
    for uri in addressable.iter().take(MAX_LINK_ADDRESSES) {
        body.push_str(&format!("\n  - read: {uri}"));
    }
    if let Some(rest) = addressable
        .len()
        .checked_sub(MAX_LINK_ADDRESSES)
        .filter(|n| *n > 0)
    {
        body.push_str(&format!(
            "\n  … and {rest} more named above, addressed the same way under cairn://mcp/{server}/"
        ));
    }
    if withheld > 0 {
        body.push_str(&format!(
            "\n  {withheld} named above had an address Cairn cannot carry and cannot be retrieved."
        ));
    }
    body
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpConnectionStatus {
    pub state: McpConnectionState,
    pub last_exit: Option<McpProcessExit>,
    pub machine: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", tag = "state", content = "machine")]
pub enum McpLastRun {
    On(String),
    NotSinceStart,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpConnectionState {
    NotConnected,
    Connected,
    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpProcessExit {
    pub status: String,
    pub at_ms: Option<u64>,
    pub stderr_tail: Vec<String>,
}

impl McpProcessExit {
    pub fn summary(&self, stderr_lines: usize) -> String {
        let tail = &self.stderr_tail[self.stderr_tail.len().saturating_sub(stderr_lines)..];
        if tail.is_empty() {
            self.status.clone()
        } else {
            format!("{}; last stderr: {}", self.status, tail.join(" | "))
        }
    }
}

// WHY: reach the brokered config's resolved credentials only at the point of connecting.
#[async_trait]
#[allow(clippy::too_many_arguments)]
pub trait McpGateway: Send + Sync {
    async fn list_placed_tools(
        &self,
        _facade: Arc<dyn PlacedFacade>,
    ) -> Result<McpToolCatalog, String> {
        Err("this host cannot reach placed MCP facades".to_string())
    }

    async fn call_placed_tool_once(
        &self,
        _facade: Arc<dyn PlacedFacade>,
        _tool: &str,
        _args: serde_json::Value,
        _timeout_ms: Option<u32>,
        _progress: Option<McpProgressSink>,
    ) -> Result<McpCallOutcome, String> {
        Err("this host cannot reach placed MCP facades".to_string())
    }

    async fn close_placed(&self, _key: &str) {}

    async fn list_tools(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
    ) -> Result<McpToolCatalog, String>;

    async fn list_tools_fresh(
        &self,
        server: &str,
        config: &BrokeredMcpConfig,
    ) -> Result<McpToolCatalog, String> {
        let _ = (server, config);
        Err("this host cannot open an unpooled MCP connection".to_string())
    }

    // WHY: empty means this host neither records nor reuses catalogs.
    fn catalog_capture_protocols(&self) -> Vec<String> {
        Vec::new()
    }

    async fn list_resources(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
    ) -> Result<Vec<McpResourceDef>, String>;

    async fn list_resource_templates(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
    ) -> Result<Vec<McpResourceTemplateDef>, String> {
        let _ = (session_key, server, config);
        Ok(Vec::new())
    }

    async fn read_resource(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
        uri: &str,
    ) -> Result<String, String>;

    // WHY: the caller, not the transport, owns the persisted round bound and task lifecycle.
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
        let _ = (operation_id, progress);
        if input_responses.is_some() || request_state.is_some() {
            return Err("this MCP host does not support continuation rounds".to_string());
        }
        self.call_tool(session_key, server, config, tool, args, timeout_ms)
            .await
            .map(McpCallOutcome::Complete)
    }

    async fn call_tool(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
        tool: &str,
        args: serde_json::Value,
        timeout_ms: Option<u32>,
    ) -> Result<McpToolCallResult, String> {
        match self
            .call_tool_once(
                session_key,
                server,
                config,
                tool,
                args,
                None,
                None,
                timeout_ms,
                None,
                None,
            )
            .await?
        {
            McpCallOutcome::Complete(result) => Ok(result),
            McpCallOutcome::InputRequired { .. } => Err("MCP tool requires user input".to_string()),
            McpCallOutcome::Task { task_id, .. } => Err(format!("MCP tool started task {task_id}")),
        }
    }

    async fn get_task(
        &self,
        _session_key: &str,
        _server: &str,
        _config: &BrokeredMcpConfig,
        task_id: &str,
    ) -> Result<McpTaskOutcome, String> {
        Err(format!(
            "MCP task '{task_id}' cannot be polled by this host"
        ))
    }

    async fn update_task(
        &self,
        _session_key: &str,
        _server: &str,
        _config: &BrokeredMcpConfig,
        task_id: &str,
        input_responses: serde_json::Value,
        operation_id: Option<&str>,
    ) -> Result<(), String> {
        let _ = (input_responses, operation_id);
        Err(format!(
            "MCP task '{task_id}' cannot accept input in this host"
        ))
    }

    // WHY: None means this host cannot observe its connections, which differs from having none.
    fn connection_status(&self, session_key: &str, server: &str) -> Option<McpConnectionStatus> {
        let _ = (session_key, server);
        None
    }

    // WHY: None means the server is not placed on a machine, or this host cannot say.
    fn last_run(&self, server: &str, config: &McpServerConfig) -> Option<McpLastRun> {
        let _ = (server, config);
        None
    }

    async fn restart_connection(&self, session_key: &str, server: &str) -> Result<bool, String> {
        let _ = (session_key, server);
        Err("this host cannot restart MCP connections".to_string())
    }

    async fn close_session(&self, session_key: &str);
}
