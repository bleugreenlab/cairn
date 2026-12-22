use async_trait::async_trait;
use cairn_common::read::ImageBlock;
use cairn_fleet::project_services::machine::{McpToolDef, PlacedFacade};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use crate::security::BrokeredMcpConfig;

pub(crate) mod untrusted;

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
                let cleaned: String = raw
                    .chars()
                    .map(|c| if is_unshowable(c) { ' ' } else { c })
                    .collect();
                let line = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
                capped(line, MAX_PROGRESS_MESSAGE_CHARS)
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

fn is_unshowable(c: char) -> bool {
    c.is_control()
        || matches!(c, '\u{200E}' | '\u{200F}' | '\u{061C}' | '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}')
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

#[derive(Debug, Clone, Default)]
pub struct McpToolCatalog {
    // WHY: absence means unknown; never fabricate a protocol binding.
    pub protocol_version: Option<String>,
    pub tools: Vec<McpToolDef>,
    pub ttl_ms: Option<u64>,
    pub cache_scope: Option<String>,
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

const MAX_RESOURCE_URI_CHARS: usize = 8192;
const MAX_RESOURCE_LABEL_CHARS: usize = 256;
const MAX_RESOURCE_DESCRIPTION_CHARS: usize = 1024;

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

impl McpResourceDef {
    pub fn is_retrievable(&self) -> bool {
        !self.uri_truncated
    }

    pub fn bounded(mut self) -> Self {
        if self.uri.chars().count() > MAX_RESOURCE_URI_CHARS {
            clamp(&mut self.uri, MAX_RESOURCE_URI_CHARS);
            self.uri_truncated = true;
        }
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

const MAX_LINK_ADDRESSES: usize = 20;

pub fn append_link_affordance(mut body: String, links: &[McpResourceDef], server: &str) -> String {
    if links.is_empty() {
        return body;
    }
    let addressable: Vec<&McpResourceDef> =
        links.iter().filter(|link| link.is_retrievable()).collect();
    let withheld = links.len() - addressable.len();
    if !body.is_empty() {
        body.push('\n');
    }
    body.push_str("\nLinked resources (references only — nothing was fetched):");
    for link in addressable.iter().take(MAX_LINK_ADDRESSES) {
        let uri = cairn_uri::CairnResource::Mcp {
            server: Some(server.to_string()),
            resource: Some(link.uri.clone()),
        }
        .to_uri();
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
            "\n  {withheld} named above had an address too long to carry and cannot be retrieved."
        ));
    }
    body
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpConnectionStatus {
    pub state: McpConnectionState,
    pub last_exit: Option<McpProcessExit>,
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

    async fn restart_connection(&self, session_key: &str, server: &str) -> Result<bool, String> {
        let _ = (session_key, server);
        Err("this host cannot restart MCP connections".to_string())
    }

    async fn close_session(&self, session_key: &str);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn link(uri: &str) -> McpResourceDef {
        McpResourceDef {
            uri: uri.to_string(),
            ..McpResourceDef::default()
        }
    }

    #[test]
    fn a_reference_with_no_usable_address_is_never_advertised_as_readable() {
        let withheld = McpResourceDef {
            uri: "data:application/pdf;base64,QUJD".to_string(),
            uri_truncated: true,
            ..McpResourceDef::default()
        };
        let body = append_link_affordance(
            "one of each".to_string(),
            &[link("https://files.example/ok.pdf"), withheld],
            "bmd",
        );
        assert!(
            body.contains("  - read: cairn://mcp/bmd/https://files.example/ok.pdf"),
            "{body}"
        );
        assert!(!body.contains("data:application/pdf"), "{body}");
    }

    #[test]
    fn link_affordance_is_a_fixed_size_footer_and_absent_without_links() {
        let untouched = append_link_affordance("plain text".to_string(), &[], "bmd");
        assert_eq!(untouched, "plain text");

        let many: Vec<McpResourceDef> = (0..500)
            .map(|n| link(&format!("https://files.example/{n}.bin")))
            .collect();
        let body = append_link_affordance(String::new(), &many, "bmd");
        assert_eq!(body.matches("  - read: ").count(), MAX_LINK_ADDRESSES);
    }

    #[test]
    fn a_persisted_outcome_without_image_anchors_still_decodes() {
        let row = r#"{"kind":"complete","text":"AX tree","images":[{"mime_type":"image/png","data":"b64"}]}"#;
        let McpCallOutcome::Complete(result) = serde_json::from_str(row).unwrap() else {
            panic!("a completed outcome");
        };
        assert_eq!(result.images, vec![ImageBlock::inline("image/png", "b64")]);

        let placed = McpCallOutcome::Complete(McpToolCallResult {
            text: "its description".into(),
            images: vec![ImageBlock::inline("image/png", "b64").placed_at(0)],
            links: Vec::new(),
        });
        let McpCallOutcome::Complete(round_trip) =
            serde_json::from_str(&serde_json::to_string(&placed).unwrap()).unwrap()
        else {
            panic!("a completed outcome");
        };
        assert_eq!(round_trip.images[0].at, Some(0));
    }

    #[test]
    fn remote_catalog_tool_definitions_do_not_enter_provider_crates() {
        let os = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("cairn-core belongs to the os workspace");
        let mut files = 0;
        for name in [
            "cairn-models",
            "cairn-models-types",
            "cairn-llm-wire",
            "cairn-inference",
        ] {
            let mut directories = vec![os.join(name).join("src")];
            while let Some(directory) = directories.pop() {
                for entry in std::fs::read_dir(&directory).unwrap_or_else(|error| {
                    panic!("cannot inspect {}: {error}", directory.display())
                }) {
                    let entry = entry.expect("provider source directory entry");
                    let path = entry.path();
                    if entry
                        .file_type()
                        .expect("provider source file type")
                        .is_dir()
                    {
                        directories.push(path);
                    } else if path.extension().is_some_and(|extension| extension == "rs") {
                        let source = std::fs::read_to_string(&path).unwrap_or_else(|error| {
                            panic!("cannot inspect {}: {error}", path.display())
                        });
                        files += 1;
                        assert!(
                            !source.contains("McpToolDef"),
                            "{} imports remote catalog metadata into the provider layer",
                            path.display()
                        );
                    }
                }
            }
        }
        assert!(files > 0, "provider guard must inspect real source files");
    }

    #[test]
    fn call_outcomes_round_trip_all_continuation_fields() {
        let outcomes = [
            McpCallOutcome::InputRequired {
                input_requests: serde_json::json!([{"id": "approval", "type": "boolean"}]),
                request_state: Some("round-2".to_string()),
            },
            McpCallOutcome::Task {
                task_id: "task-7".to_string(),
                poll_interval_ms: Some(250),
                ttl_ms: Some(30_000),
            },
        ];

        for outcome in outcomes {
            let json = serde_json::to_value(&outcome).unwrap();
            let decoded: McpCallOutcome = serde_json::from_value(json.clone()).unwrap();
            match decoded {
                McpCallOutcome::InputRequired {
                    input_requests,
                    request_state,
                } => {
                    assert_eq!(json["kind"], "input_required");
                    assert_eq!(input_requests[0]["id"], "approval");
                    assert_eq!(request_state.as_deref(), Some("round-2"));
                }
                McpCallOutcome::Task {
                    task_id,
                    poll_interval_ms,
                    ttl_ms,
                } => {
                    assert_eq!(json["kind"], "task");
                    assert_eq!(task_id, "task-7");
                    assert_eq!(poll_interval_ms, Some(250));
                    assert_eq!(ttl_ms, Some(30_000));
                }
                McpCallOutcome::Complete(_) => panic!("unexpected complete outcome"),
            }
        }
    }

    fn report_link() -> McpResourceDef {
        McpResourceDef {
            uri: "https://files.example/report.pdf".to_string(),
            name: Some("report.pdf".to_string()),
            title: Some("Q3 report".to_string()),
            description: Some("Rendered quarterly report".to_string()),
            mime_type: Some("application/pdf".to_string()),
            size: Some(524_288_000),
            uri_truncated: false,
        }
    }

    #[test]
    fn every_untrusted_field_of_a_reference_is_bounded() {
        let flood = "A".repeat(100_000);
        let bounded = McpResourceDef {
            uri: format!("data:application/pdf;base64,{flood}"),
            name: Some(flood.clone()),
            title: Some(flood.clone()),
            description: Some(flood.clone()),
            mime_type: Some(flood.clone()),
            size: Some(100_000),
            uri_truncated: false,
        }
        .bounded();

        let marker = "…[truncated]";
        assert_eq!(
            bounded.uri.chars().count(),
            MAX_RESOURCE_URI_CHARS + marker.chars().count()
        );
        assert!(bounded.uri_truncated);
        assert!(!bounded.is_retrievable());
        assert_eq!(
            bounded.name.as_deref().unwrap().chars().count(),
            MAX_RESOURCE_LABEL_CHARS + marker.chars().count()
        );
        assert_eq!(
            bounded.description.as_deref().unwrap().chars().count(),
            MAX_RESOURCE_DESCRIPTION_CHARS + marker.chars().count()
        );
        assert!(bounded.title.as_deref().unwrap().ends_with(marker));
        assert!(bounded.mime_type.as_deref().unwrap().ends_with(marker));

        assert_eq!(report_link().bounded(), report_link());
        let presigned = McpResourceDef {
            uri: format!("https://bucket.example/o?sig={}", "a".repeat(4_000)),
            ..McpResourceDef::default()
        }
        .bounded();
        assert!(presigned.is_retrievable());
        assert!(!presigned.uri.contains("truncated"));
    }
}
