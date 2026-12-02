//! The typed event on each stdout line.
//!
//! Every line is a JSON object whose `event` names its kind and whose payload
//! sits under a key of the same name (`step_update`, `result`), except `init`,
//! which carries `conversation_id` beside its payload, and `command_result`,
//! whose payload key is `command`. Optional fields stay optional: a field the
//! measured CLI emitted only sometimes (`usage`, `finished_reason`,
//! `denied_actions`) is never defaulted into a value it did not send.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The generic tool every MCP call arrives as. Its parameters name the server
/// (`ServerName`), the tool (`ToolName`), and the call's `Arguments`.
pub const MCP_CALL_TOOL: &str = "call_mcp_tool";

/// The permission mode `init` reports when no blanket approval was given: a
/// tool not covered by an allow rule is denied, because headless mode cannot
/// ask. `always-proceed` (`--dangerously-skip-permissions`) is the other
/// measured value.
pub const REVIEW_PERMISSION_MODE: &str = "request-review";

/// One stdout line.
#[derive(Debug, Clone, PartialEq)]
pub enum AgyEvent {
    Init(Init),
    StepUpdate(StepUpdate),
    Result(AgyResult),
    /// A slash command's structured answer (`/usage`), printed before the
    /// `result` that closes it.
    CommandResult(CommandResult),
    /// An event kind this module does not know, kept whole so a CLI upgrade
    /// that adds one is visible rather than silently dropped.
    Unknown {
        event: String,
        raw: Value,
    },
}

/// The first line of every process, fresh or resumed.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Init {
    /// Read from beside the payload, not inside it.
    #[serde(skip)]
    pub conversation_id: String,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub cwd: Option<String>,
    /// The native tools the CLI declared. MCP tools are not listed
    /// individually; they arrive through [`MCP_CALL_TOOL`].
    #[serde(default)]
    pub tools: Vec<String>,
    #[serde(default)]
    pub permission_mode: Option<String>,
}

impl Init {
    /// Whether the process runs under per-rule review rather than blanket
    /// approval. An unattended Cairn session must never run otherwise.
    pub fn is_review_mode(&self) -> bool {
        self.permission_mode.as_deref() == Some(REVIEW_PERMISSION_MODE)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(from = "String")]
pub enum StepState {
    Active,
    Done,
    Error,
    Other(String),
}

impl From<String> for StepState {
    fn from(value: String) -> Self {
        match value.as_str() {
            "ACTIVE" => Self::Active,
            "DONE" => Self::Done,
            "ERROR" => Self::Error,
            _ => Self::Other(value),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(from = "String")]
pub enum StepType {
    UserInput,
    AgentResponse,
    Tool,
    SystemMessage,
    /// Documented (with its own usage) but not observed in the recorded runs.
    Checkpoint,
    Other(String),
}

impl From<String> for StepType {
    fn from(value: String) -> Self {
        match value.as_str() {
            "user_input" => Self::UserInput,
            "agent_response" => Self::AgentResponse,
            "tool" => Self::Tool,
            "system_message" => Self::SystemMessage,
            "checkpoint" => Self::Checkpoint,
            _ => Self::Other(value),
        }
    }
}

/// The token counters a step or a result carries. Each is optional: a
/// counter the CLI did not send is unknown, never zero.
///
/// On this wire `input_tokens` excludes cache reads (they are reported
/// beside it), `total_tokens` is `input + output` without cache reads, and
/// `thinking_tokens` is, by every recorded row's arithmetic, a part of
/// `output_tokens` rather than an addition to it. That last relationship is
/// inferred from measurement, not stated by the vendor's schema, so thinking
/// is kept as a breakdown and never added to anything.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgyUsage {
    #[serde(default)]
    pub input_tokens: Option<u64>,
    #[serde(default)]
    pub output_tokens: Option<u64>,
    #[serde(default)]
    pub thinking_tokens: Option<u64>,
    #[serde(default)]
    pub cache_read_tokens: Option<u64>,
    #[serde(default)]
    pub total_tokens: Option<u64>,
}

impl AgyUsage {
    /// Every counter present and zero: the baseline of a conversation that
    /// has not yet run a turn.
    pub const ZERO: Self = Self {
        input_tokens: Some(0),
        output_tokens: Some(0),
        thinking_tokens: Some(0),
        cache_read_tokens: Some(0),
        total_tokens: Some(0),
    };

    /// The counters by name, in a fixed order.
    pub(crate) fn fields(&self) -> [(&'static str, Option<u64>); 5] {
        [
            ("input_tokens", self.input_tokens),
            ("output_tokens", self.output_tokens),
            ("thinking_tokens", self.thinking_tokens),
            ("cache_read_tokens", self.cache_read_tokens),
            ("total_tokens", self.total_tokens),
        ]
    }

    pub(crate) fn from_fields(values: [Option<u64>; 5]) -> Self {
        let [input_tokens, output_tokens, thinking_tokens, cache_read_tokens, total_tokens] =
            values;
        Self {
            input_tokens,
            output_tokens,
            thinking_tokens,
            cache_read_tokens,
            total_tokens,
        }
    }
}

/// A failed tool step's error.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ToolError {
    #[serde(default, rename = "type")]
    pub kind: Option<String>,
    #[serde(default)]
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ToolInfo {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub parameters: Value,
    /// Present on a finished step that returned something. A native search
    /// step finished with none, so absence is not failure.
    #[serde(default)]
    pub output: Option<Value>,
    #[serde(default)]
    pub error: Option<ToolError>,
}

/// An MCP call, read out of a tool step. agy 1.5.21 reports one in either of
/// two shapes, both recorded: the generic [`MCP_CALL_TOOL`] with the server,
/// tool, and arguments in its parameters, or a direct `mcp_<server>_<tool>`
/// tool whose parameters are the arguments.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct McpCall<'a> {
    pub server: &'a str,
    pub tool: &'a str,
    pub arguments: &'a Value,
}

impl McpCall<'_> {
    /// The name Cairn's transcripts give an MCP tool on every CLI:
    /// `mcp__<server>__<tool>`.
    pub fn qualified_name(&self) -> String {
        format!("mcp__{}__{}", self.server, self.tool)
    }
}

impl ToolInfo {
    /// The MCP call this step makes, when it is one. `servers` names the
    /// attached MCP servers: a direct `mcp_<server>_<tool>` name is read only
    /// against them (the longest that fits), because a server name may itself
    /// contain `_` and the name alone cannot say where the server ends.
    pub fn mcp_call<'a>(&'a self, servers: &'a [String]) -> Option<McpCall<'a>> {
        static NULL: Value = Value::Null;
        if self.name == MCP_CALL_TOOL {
            return Some(McpCall {
                server: self.parameters.get("ServerName")?.as_str()?,
                tool: self.parameters.get("ToolName")?.as_str()?,
                arguments: self.parameters.get("Arguments").unwrap_or(&NULL),
            });
        }
        let rest = self.name.strip_prefix("mcp_")?;
        servers
            .iter()
            .filter_map(|server| {
                let tool = rest.strip_prefix(server.as_str())?.strip_prefix('_')?;
                (!tool.is_empty()).then_some((server.as_str(), tool))
            })
            .max_by_key(|(server, _)| server.len())
            .map(|(server, tool)| McpCall {
                server,
                tool,
                arguments: &self.parameters,
            })
    }

    /// The tool's output as text: a string as is, anything else as JSON.
    pub fn output_text(&self) -> Option<String> {
        self.output.as_ref().map(|output| match output {
            Value::String(text) => text.clone(),
            other => other.to_string(),
        })
    }
}

/// One step of the conversation changing state. A step is identified within
/// its conversation by `step_index`, which keeps counting across turns and
/// across a resumed process.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct StepUpdate {
    pub conversation_id: String,
    pub step_index: u64,
    pub state: StepState,
    pub step_type: StepType,
    /// Streamed assistant text for an `agent_response` step. Each update
    /// carries only its new text; the final `DONE` update may carry the last
    /// piece (often a newline).
    #[serde(default)]
    pub text_delta: Option<String>,
    #[serde(default)]
    pub duration_seconds: Option<f64>,
    /// This one model call's counters (not cumulative). Sent on a finished
    /// `agent_response`; tool steps carry none.
    #[serde(default)]
    pub usage: Option<AgyUsage>,
    #[serde(default)]
    pub tool_name: Option<String>,
    #[serde(default)]
    pub tool_info: Option<ToolInfo>,
}

impl StepUpdate {
    /// The tool this step runs, by the name its info gives, else the step's.
    pub fn tool(&self) -> Option<&str> {
        self.tool_info
            .as_ref()
            .map(|info| info.name.as_str())
            .filter(|name| !name.is_empty())
            .or(self.tool_name.as_deref())
    }

    /// The MCP call this step makes, given the attached servers.
    pub fn mcp_call<'a>(&'a self, servers: &'a [String]) -> Option<McpCall<'a>> {
        self.tool_info.as_ref()?.mcp_call(servers)
    }

    /// The name a transcript records this tool step under: an MCP call as
    /// `mcp__<server>__<tool>`, a native tool by its own name.
    pub fn transcript_tool_name(&self, servers: &[String]) -> Option<String> {
        if let Some(call) = self.mcp_call(servers) {
            return Some(call.qualified_name());
        }
        self.tool().map(str::to_string)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(from = "String")]
pub enum ResultStatus {
    Success,
    Error,
    Other(String),
}

impl From<String> for ResultStatus {
    fn from(value: String) -> Self {
        match value.as_str() {
            "SUCCESS" => Self::Success,
            "ERROR" => Self::Error,
            _ => Self::Other(value),
        }
    }
}

/// Why a turn stopped, beyond its status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FinishedReason {
    /// The field was absent: the turn ran to its own end.
    Natural,
    /// The CLI's `--print-timeout` fired with the turn still in progress. The
    /// response is partial, and a tool may still be running.
    PrintTimeout,
    /// SIGINT ended the turn; the process exits after it.
    Interrupted,
    /// The CLI refused or failed the turn (`error` says why).
    Error,
    Other(String),
}

/// Something headless mode refused because no rule allowed it and it could
/// not ask. Reported on a result whose status may still be `SUCCESS`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeniedAction {
    #[serde(default)]
    pub action: String,
    #[serde(default)]
    pub display_name: Option<String>,
}

/// The last line of every turn.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct AgyResult {
    /// Empty on a slash command's result, which belongs to no turn.
    #[serde(default)]
    pub conversation_id: String,
    pub status: ResultStatus,
    /// The turn's assistant text. On a print timeout this is whatever text the
    /// CLI had, which may be an earlier turn's.
    #[serde(default)]
    pub response: String,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub duration_seconds: Option<f64>,
    /// Cumulative over the conversation, like `usage`.
    #[serde(default)]
    pub num_turns: Option<u64>,
    /// Cumulative over the conversation, across process restarts.
    #[serde(default)]
    pub usage: Option<AgyUsage>,
    #[serde(default)]
    pub finished_reason: Option<String>,
    #[serde(default)]
    pub denied_actions: Vec<DeniedAction>,
    #[serde(default)]
    pub command: Option<Value>,
}

impl AgyResult {
    pub fn finished_reason(&self) -> FinishedReason {
        match self.finished_reason.as_deref() {
            None => FinishedReason::Natural,
            Some("print_timeout") => FinishedReason::PrintTimeout,
            Some("interrupted") => FinishedReason::Interrupted,
            Some("error") => FinishedReason::Error,
            Some(other) => FinishedReason::Other(other.to_string()),
        }
    }
}

/// A slash command's structured answer.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct CommandResult {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub data: Value,
}

/// One quota window `/usage` reports, exactly as the CLI printed it.
#[derive(Debug, Clone, PartialEq)]
pub struct QuotaBucket {
    /// The model group the window covers (`Gemini Models`).
    pub group: String,
    pub id: String,
    pub name: String,
    pub window: Option<String>,
    /// What is left, 0 to 1. Absent is unknown, never zero.
    pub remaining_fraction: Option<f64>,
    /// When the window refills (RFC 3339). The CLI prints the Unix epoch for a
    /// window nothing has drawn on; that reads as no reset time.
    pub reset_time: Option<String>,
}

impl CommandResult {
    /// The quota windows of a `/usage` answer; empty for any other command.
    pub fn quota_buckets(&self) -> Vec<QuotaBucket> {
        if self.name != "usage" {
            return Vec::new();
        }
        let text =
            |value: &Value, key: &str| value.get(key).and_then(Value::as_str).map(str::to_string);
        let groups = self.data.get("groups").and_then(Value::as_array);
        groups
            .into_iter()
            .flatten()
            .flat_map(|group| {
                let group_name = text(group, "name").unwrap_or_default();
                let buckets = group.get("buckets").and_then(Value::as_array);
                buckets
                    .into_iter()
                    .flatten()
                    .map(move |bucket| QuotaBucket {
                        group: group_name.clone(),
                        id: text(bucket, "id").unwrap_or_default(),
                        name: text(bucket, "name").unwrap_or_default(),
                        window: text(bucket, "window"),
                        remaining_fraction: bucket
                            .get("remaining_fraction")
                            .and_then(Value::as_f64),
                        reset_time: text(bucket, "reset_time")
                            .filter(|time| !time.starts_with("1970-01-01")),
                    })
            })
            .collect()
    }
}

/// Parse one stdout line. A line that is not a JSON object with an `event`,
/// or whose known event lacks its payload, is an error: a truncated or
/// corrupted line must not read as an event that never happened.
pub fn parse_event(line: &str) -> Result<AgyEvent, String> {
    let raw: Value = serde_json::from_str(line.trim())
        .map_err(|error| format!("agy stream line is not JSON: {error}"))?;
    let event = raw
        .get("event")
        .and_then(Value::as_str)
        .ok_or_else(|| "agy stream line has no `event`".to_string())?
        .to_string();
    let payload = |key: &str| {
        raw.get(key)
            .cloned()
            .ok_or_else(|| format!("agy `{event}` event has no `{key}` payload"))
    };
    let invalid = |error: serde_json::Error| format!("agy `{event}` event is malformed: {error}");
    Ok(match event.as_str() {
        "init" => {
            let mut init: Init = serde_json::from_value(payload("init")?).map_err(invalid)?;
            init.conversation_id = raw
                .get("conversation_id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            AgyEvent::Init(init)
        }
        "step_update" => {
            AgyEvent::StepUpdate(serde_json::from_value(payload("step_update")?).map_err(invalid)?)
        }
        "result" => AgyEvent::Result(serde_json::from_value(payload("result")?).map_err(invalid)?),
        "command_result" => {
            AgyEvent::CommandResult(serde_json::from_value(payload("command")?).map_err(invalid)?)
        }
        _ => AgyEvent::Unknown { event, raw },
    })
}
