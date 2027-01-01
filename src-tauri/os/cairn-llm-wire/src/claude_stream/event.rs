use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClaudeEvent {
    System {
        subtype: String,
        #[serde(default)]
        session_id: String,
        #[serde(flatten)]
        data: Value,
    },
    User {
        uuid: String,
        session_id: String,
        message: ClaudeMessage,
        #[serde(default)]
        parent_tool_use_id: Option<String>,
        #[serde(default)]
        refusal_retry: bool,
    },
    Assistant {
        uuid: String,
        session_id: String,
        message: ClaudeMessage,
        #[serde(default)]
        parent_tool_use_id: Option<String>,
        #[serde(default)]
        is_api_error_message: bool,
        #[serde(default)]
        api_error_status: Option<u32>,
        #[serde(default)]
        error_details: Option<String>,
    },
    Result {
        subtype: String,
        session_id: String,
        #[serde(default)]
        is_error: bool,
        #[serde(default)]
        duration_ms: Option<u64>,
        #[serde(default)]
        num_turns: Option<u32>,
        #[serde(default)]
        total_cost_usd: Option<f64>,
        #[serde(default)]
        result: Option<String>,
        #[serde(default)]
        usage: Option<Usage>,
        #[serde(flatten)]
        data: Value,
    },
    #[serde(rename = "stream_event")]
    StreamEvent {
        session_id: String,
        #[serde(default)]
        parent_tool_use_id: Option<String>,
        #[serde(rename = "event")]
        inner: StreamEventInner,
    },
    ControlResponse {
        request_id: String,
        response: ControlResponseInner,
    },
    RateLimitEvent {
        rate_limit_info: RateLimitInfo,
    },
    #[serde(other)]
    Unknown,
}

impl ClaudeEvent {
    pub fn kind(&self) -> &'static str {
        match self {
            ClaudeEvent::System { .. } => "system",
            ClaudeEvent::User { .. } => "user",
            ClaudeEvent::Assistant { .. } => "assistant",
            ClaudeEvent::Result { .. } => "result",
            ClaudeEvent::StreamEvent { .. } => "stream_event",
            ClaudeEvent::ControlResponse { .. } => "control_response",
            ClaudeEvent::RateLimitEvent { .. } => "rate_limit_event",
            ClaudeEvent::Unknown => "unknown",
        }
    }

    pub fn control_request_id(&self) -> Option<&str> {
        match self {
            ClaudeEvent::ControlResponse { request_id, .. } => Some(request_id),
            _ => None,
        }
    }

    // WHY: with `CLAUDE_CODE_OAUTH_401_WAIT_MS` set, the CLI waits for a token
    // before retrying a 401, so a 401 here is not final.
    pub fn api_retry_status(&self) -> Option<u16> {
        match self {
            ClaudeEvent::System { subtype, data, .. } if subtype == "api_retry" => data
                .get("error_status")
                .and_then(Value::as_u64)
                .and_then(|status| u16::try_from(status).ok()),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RateLimitInfo {
    #[serde(default)]
    pub status: String,
    #[serde(default, rename = "rateLimitType")]
    pub rate_limit_type: Option<String>,
    #[serde(default, rename = "resetsAt")]
    pub resets_at: Option<i64>,
    #[serde(default, rename = "overageResetsAt")]
    pub overage_resets_at: Option<i64>,
    #[serde(flatten, default)]
    extra: Value,
}

impl RateLimitInfo {
    pub fn is_blocking(&self) -> bool {
        let status = self.status.to_ascii_lowercase();
        matches!(status.as_str(), "rejected" | "blocked" | "exhausted")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "subtype", rename_all = "snake_case")]
pub enum ControlResponseInner {
    Success {
        #[serde(default)]
        response: Option<Value>,
    },
    Error {
        #[serde(default, alias = "error")]
        message: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StreamEventInner {
    MessageStart {
        #[serde(default)]
        message: Option<Value>,
    },
    ContentBlockStart {
        index: usize,
        #[serde(default)]
        content_block: Option<Value>,
    },
    ContentBlockDelta {
        index: usize,
        delta: DeltaContent,
    },
    ContentBlockStop {
        index: usize,
    },
    MessageDelta {
        #[serde(default)]
        delta: Option<Value>,
        #[serde(default)]
        usage: Option<Value>,
    },
    MessageStop,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DeltaContent {
    TextDelta {
        text: String,
    },
    ThinkingDelta {
        thinking: String,
    },
    InputJsonDelta {
        partial_json: String,
    },
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaudeMessage {
    pub role: String,
    pub content: MessageContentInner,
    #[serde(default)]
    pub stop_reason: Option<String>,
    #[serde(default)]
    pub stop_details: Option<Value>,
}

impl ClaudeMessage {
    pub fn text(&self) -> String {
        match &self.content {
            MessageContentInner::Text(text) => text.clone(),
            MessageContentInner::Blocks(blocks) => blocks
                .iter()
                .filter_map(|block| match block {
                    ContentBlock::Text { text } => Some(text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum MessageContentInner {
    Text(String),
    Blocks(Vec<ContentBlock>),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContentBlock {
    Text {
        text: String,
    },
    ToolUse {
        id: String,
        name: String,
        input: Value,
    },
    ToolResult {
        tool_use_id: String,
        content: Value,
        #[serde(default)]
        is_error: Option<bool>,
    },
    Thinking {
        thinking: String,
    },
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Usage {
    #[serde(default)]
    pub input_tokens: u32,
    #[serde(default)]
    pub output_tokens: u32,
    #[serde(default)]
    pub cache_creation_input_tokens: Option<u32>,
    #[serde(default)]
    pub cache_read_input_tokens: Option<u32>,
    #[serde(default)]
    pub output_tokens_details: Option<OutputTokensDetails>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OutputTokensDetails {
    #[serde(default)]
    pub thinking_tokens: Option<u32>,
}

pub fn parse_event(line: &str) -> Result<(ClaudeEvent, Value), String> {
    let raw: Value =
        serde_json::from_str(line).map_err(|e| format!("Failed to parse JSON: {}", e))?;
    let normalized = normalize_control_response(raw.clone());

    let event: ClaudeEvent =
        serde_json::from_value(normalized).map_err(|e| format!("Failed to parse event: {}", e))?;

    Ok((event, raw))
}

fn normalize_control_response(raw: Value) -> Value {
    let Value::Object(mut outer) = raw else {
        return raw;
    };

    if outer.get("type").and_then(Value::as_str) != Some("control_response") {
        return Value::Object(outer);
    }

    if outer.contains_key("request_id") {
        return Value::Object(outer);
    }

    let request_id = outer
        .get("response")
        .and_then(Value::as_object)
        .and_then(|response| response.get("request_id"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let Some(request_id) = request_id else {
        return Value::Object(outer);
    };

    outer.insert("request_id".to_string(), Value::String(request_id));
    if let Some(Value::Object(response)) = outer.get_mut("response") {
        response.remove("request_id");
    }

    Value::Object(outer)
}

pub fn extract_tool_start(content_block: &Value) -> Option<(Option<String>, String)> {
    if content_block.get("type").and_then(|value| value.as_str()) != Some("tool_use") {
        return None;
    }
    let name = content_block.get("name").and_then(|value| value.as_str())?;
    let id = content_block
        .get("id")
        .and_then(|value| value.as_str())
        .map(str::to_string);
    Some((id, name.to_string()))
}

pub fn message_start_usage(message: Option<&Value>) -> Option<Usage> {
    message?
        .get("usage")
        .and_then(|usage| serde_json::from_value(usage.clone()).ok())
}

pub fn parse_thinking_tokens_estimate(data: &Value) -> Option<u32> {
    data.get("estimated_tokens")
        .and_then(|value| value.as_u64())
        .and_then(|tokens| u32::try_from(tokens).ok())
}
