use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageContent {
    pub text: String,
    pub images: Vec<MessageImage>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageImage {
    pub mime_type: String,
    pub bytes: Vec<u8>,
    pub stored_uri: Option<String>,
}

impl MessageContent {
    pub fn is_blank(&self) -> bool {
        self.text.trim().is_empty() && self.images.is_empty()
    }

    pub fn text(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            images: Vec::new(),
        }
    }

    pub fn with_text(&self, text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            images: self.images.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InputError {
    NotAccepted(String),
    Unconfirmed(String),
}

impl InputError {
    pub fn not_accepted(reason: impl Into<String>) -> Self {
        Self::NotAccepted(reason.into())
    }

    pub fn reason(&self) -> &str {
        match self {
            Self::NotAccepted(reason) | Self::Unconfirmed(reason) => reason,
        }
    }
}

impl std::fmt::Display for InputError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.reason())
    }
}

impl std::error::Error for InputError {}

// WHY: an error nobody classified may follow a write the provider read, and re-sending that input
// could deliver it twice.
impl From<String> for InputError {
    fn from(reason: String) -> Self {
        Self::Unconfirmed(reason)
    }
}

impl From<InputError> for String {
    fn from(error: InputError) -> Self {
        match error {
            InputError::NotAccepted(reason) | InputError::Unconfirmed(reason) => reason,
        }
    }
}

pub(crate) const EMPTY_MESSAGE_REFUSAL: &str = "Refusing to send a user message with no text and no images: an empty text block is rejected by the provider, and a harness that persists one makes every later resume of the conversation fail the same way.";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolUseInfo {
    pub id: String,
    pub name: String,
    pub input: Value,
}

#[derive(Debug, Clone, Default)]
pub struct ReplayEvent {
    pub content: Option<String>,
    pub tool_uses: Option<Vec<ToolUseInfo>>,
    pub tool_use_id: Option<String>,
    pub tool_result: Option<String>,
    pub raw: Option<Value>,
}

pub const EMPTY_TOOL_RESULT: &str = "The tool returned no output.";

pub const INTERRUPTED_TOOL_RESULT: &str = "Interrupted before the tool result was recorded.";

pub const SKIPPED_TOOL_RESULT: &str =
    "Skipped: turn suspended pending user response / task result.";

pub fn stored_reasoning_details(event: &ReplayEvent) -> Option<serde_json::Value> {
    event
        .raw
        .as_ref()
        .and_then(|raw| {
            // WHY: writers store reasoning under camelCase or snake_case keys,
            // so both are read.
            raw.get("reasoning_details")
                .or_else(|| raw.get("reasoningDetails"))
        })
        .filter(|value| {
            !value.is_null()
                && !matches!(value, serde_json::Value::Array(items) if items.is_empty())
        })
        .cloned()
}
