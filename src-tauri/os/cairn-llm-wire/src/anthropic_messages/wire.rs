use crate::replay::MessageContent;
use crate::TurnUsage;
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

pub const SYSTEM_ROLE: &str = "system";
pub const USER_ROLE: &str = "user";
pub const ASSISTANT_ROLE: &str = "assistant";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessagesMessage {
    pub role: String,
    pub content: Vec<ContentBlock>,
}

impl MessagesMessage {
    pub fn system(text: String) -> Self {
        Self {
            role: SYSTEM_ROLE.to_string(),
            content: vec![ContentBlock::Text { text }],
        }
    }

    pub fn assistant(content: Vec<ContentBlock>) -> Self {
        Self {
            role: ASSISTANT_ROLE.to_string(),
            content,
        }
    }

    pub fn user_content(content: &MessageContent) -> Self {
        let mut blocks = Vec::with_capacity(content.images.len() + 1);
        if !content.text.trim().is_empty() {
            blocks.push(ContentBlock::Text {
                text: content.text.clone(),
            });
        }
        blocks.extend(content.images.iter().map(|image| ContentBlock::Image {
            source: ImageSource {
                kind: "base64".to_string(),
                media_type: image.mime_type.clone(),
                data: base64::engine::general_purpose::STANDARD.encode(&image.bytes),
            },
        }));
        Self {
            role: USER_ROLE.to_string(),
            content: blocks,
        }
    }

    pub fn withhold_images(&mut self, note: &str) -> bool {
        let mut withheld = false;
        for block in &mut self.content {
            if matches!(block, ContentBlock::Image { .. }) {
                *block = ContentBlock::Text { text: note.into() };
                withheld = true;
            }
        }
        withheld
    }

    pub fn tool_result(tool_use_id: String, content: String) -> Self {
        Self {
            role: USER_ROLE.to_string(),
            content: vec![ContentBlock::ToolResult {
                tool_use_id,
                content,
                is_error: false,
            }],
        }
    }

    pub fn tool_use_ids(&self) -> Vec<String> {
        self.content
            .iter()
            .filter_map(|block| match block {
                ContentBlock::ToolUse { id, .. } => Some(id.clone()),
                _ => None,
            })
            .collect()
    }

    pub fn estimated_chars(&self) -> usize {
        self.content.iter().map(ContentBlock::estimated_chars).sum()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContentBlock {
    Text {
        text: String,
    },
    Thinking {
        thinking: String,
        // WHY: Anthropic rejects a missing or altered signature, so it is
        // replayed verbatim.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signature: Option<String>,
    },
    RedactedThinking {
        data: String,
    },
    Image {
        source: ImageSource,
    },
    ToolUse {
        id: String,
        name: String,
        input: Value,
    },
    ToolResult {
        tool_use_id: String,
        content: String,
        #[serde(default, skip_serializing_if = "is_false")]
        is_error: bool,
    },
    #[serde(other)]
    Unknown,
}

fn is_false(value: &bool) -> bool {
    !*value
}

impl ContentBlock {
    pub fn is_replayable(&self) -> bool {
        !matches!(self, ContentBlock::Unknown)
    }

    pub fn estimated_chars(&self) -> usize {
        match self {
            ContentBlock::Text { text } => text.len(),
            ContentBlock::Thinking { thinking, .. } => thinking.len(),
            ContentBlock::RedactedThinking { data } => data.len(),
            ContentBlock::Image { source } => source.data.len(),
            ContentBlock::ToolUse { name, input, .. } => name.len() + input.to_string().len(),
            ContentBlock::ToolResult { content, .. } => content.len(),
            ContentBlock::Unknown => 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImageSource {
    #[serde(rename = "type")]
    pub kind: String,
    pub media_type: String,
    pub data: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct MessagesUsage {
    #[serde(default)]
    pub input_tokens: Option<i32>,
    #[serde(default)]
    pub output_tokens: Option<i32>,
    #[serde(default)]
    pub cache_creation_input_tokens: Option<i32>,
    #[serde(default)]
    pub cache_read_input_tokens: Option<i32>,
    #[serde(default)]
    pub cache_creation: Option<CacheCreation>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CacheCreation {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ephemeral_5m_input_tokens: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ephemeral_1h_input_tokens: Option<i32>,
}

impl MessagesUsage {
    pub fn into_turn_usage(self, cost: Option<f64>) -> TurnUsage {
        let mut usage = TurnUsage::from_anthropic(
            self.input_tokens,
            self.output_tokens,
            self.cache_read_input_tokens,
            self.cache_creation_input_tokens,
            cost,
        );
        if let Some(split) = self
            .cache_creation
            .and_then(|split| serde_json::to_value(split).ok())
        {
            if let Value::Object(details) = usage
                .prompt_tokens_details
                .get_or_insert_with(|| Value::Object(serde_json::Map::new()))
            {
                details.insert("cache_creation".to_string(), split);
            }
        }
        usage
    }

    // WHY: `message_start` reports zeroed counts and `message_delta` reports
    // the real ones, so a later non-zero value wins.
    fn merge(&mut self, other: &MessagesUsage) {
        if other.input_tokens.is_some_and(|tokens| tokens > 0) || self.input_tokens.is_none() {
            self.input_tokens = other.input_tokens.or(self.input_tokens);
        }
        if other.output_tokens.is_some_and(|tokens| tokens > 0) || self.output_tokens.is_none() {
            self.output_tokens = other.output_tokens.or(self.output_tokens);
        }
        if other.cache_read_input_tokens.is_some() {
            self.cache_read_input_tokens = other.cache_read_input_tokens;
        }
        if other.cache_creation_input_tokens.is_some() {
            self.cache_creation_input_tokens = other.cache_creation_input_tokens;
        }
        if other.cache_creation.is_some() {
            self.cache_creation = other.cache_creation.clone();
        }
    }
}

// WHY: the gateway reports cost as a JSON string.
pub fn parse_cost(value: Option<&Value>) -> Option<f64> {
    match value? {
        Value::Number(number) => number.as_f64(),
        Value::String(text) => text.parse().ok(),
        _ => None,
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct MessagesResponse {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub content: Vec<ContentBlock>,
    #[serde(default)]
    pub stop_reason: Option<String>,
    #[serde(default)]
    pub usage: Option<MessagesUsage>,
    #[serde(default)]
    pub cost: Option<Value>,
    #[serde(default)]
    pub streamed_text: bool,
    // WHY: a truncated argument string does not parse, so the repair path
    // reads this raw text, not the emptied object.
    #[serde(skip)]
    pub raw_tool_input: HashMap<String, String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ApiError {
    #[serde(default)]
    pub r#type: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StreamEvent {
    MessageStart {
        message: StreamStartMessage,
    },
    ContentBlockStart {
        index: usize,
        content_block: ContentBlock,
    },
    ContentBlockDelta {
        index: usize,
        delta: BlockDelta,
    },
    ContentBlockStop {
        #[allow(dead_code)]
        index: usize,
    },
    MessageDelta {
        #[serde(default)]
        delta: MessageDeltaFields,
        #[serde(default)]
        usage: Option<MessagesUsage>,
    },
    MessageStop,
    Ping {
        #[serde(default)]
        cost: Option<Value>,
    },
    Error {
        error: ApiError,
    },
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StreamStartMessage {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub usage: Option<MessagesUsage>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct MessageDeltaFields {
    #[serde(default)]
    pub stop_reason: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum BlockDelta {
    TextDelta {
        text: String,
    },
    InputJsonDelta {
        partial_json: String,
    },
    ThinkingDelta {
        thinking: String,
    },
    SignatureDelta {
        signature: String,
    },
    #[serde(other)]
    Unknown,
}

#[derive(Debug)]
enum BlockBuilder {
    Text(String),
    Thinking {
        thinking: String,
        signature: Option<String>,
    },
    RedactedThinking(String),
    ToolUse {
        id: String,
        name: String,
        json: String,
    },
    Ignored,
}

#[derive(Debug, Default)]
pub struct StreamingMessage {
    pub id: Option<String>,
    pub model: Option<String>,
    pub stop_reason: Option<String>,
    pub usage: Option<MessagesUsage>,
    pub cost: Option<f64>,
    stopped: bool,
    blocks: Vec<BlockBuilder>,
}

impl StreamingMessage {
    pub fn apply(&mut self, event: &StreamEvent) {
        match event {
            StreamEvent::MessageStart { message } => {
                if self.id.is_none() {
                    self.id = message.id.clone();
                }
                if self.model.is_none() {
                    self.model = message.model.clone();
                }
                if let Some(usage) = &message.usage {
                    self.usage.get_or_insert_with(Default::default).merge(usage);
                }
            }
            StreamEvent::ContentBlockStart {
                index,
                content_block,
            } => {
                let builder = match content_block {
                    ContentBlock::Text { text } => BlockBuilder::Text(text.clone()),
                    ContentBlock::Thinking {
                        thinking,
                        signature,
                    } => BlockBuilder::Thinking {
                        thinking: thinking.clone(),
                        signature: signature.clone(),
                    },
                    ContentBlock::RedactedThinking { data } => {
                        BlockBuilder::RedactedThinking(data.clone())
                    }
                    ContentBlock::ToolUse { id, name, input } => BlockBuilder::ToolUse {
                        id: id.clone(),
                        name: name.clone(),
                        // WHY: a streaming block start sends `{}` and fills
                        // input through deltas, so the empty object is not
                        // concatenated.
                        json: match input {
                            Value::Object(map) if map.is_empty() => String::new(),
                            other => other.to_string(),
                        },
                    },
                    _ => BlockBuilder::Ignored,
                };
                self.set_block(*index, builder);
            }
            StreamEvent::ContentBlockDelta { index, delta } => {
                let Some(builder) = self.blocks.get_mut(*index) else {
                    return;
                };
                match (builder, delta) {
                    (BlockBuilder::Text(text), BlockDelta::TextDelta { text: delta }) => {
                        text.push_str(delta)
                    }
                    (
                        BlockBuilder::ToolUse { json, .. },
                        BlockDelta::InputJsonDelta { partial_json },
                    ) => json.push_str(partial_json),
                    (
                        BlockBuilder::Thinking { thinking, .. },
                        BlockDelta::ThinkingDelta { thinking: delta },
                    ) => thinking.push_str(delta),
                    (
                        BlockBuilder::Thinking { signature, .. },
                        BlockDelta::SignatureDelta { signature: delta },
                    ) => signature.get_or_insert_with(String::new).push_str(delta),
                    _ => {}
                }
            }
            StreamEvent::MessageDelta { delta, usage } => {
                if let Some(reason) = &delta.stop_reason {
                    self.stop_reason = Some(reason.clone());
                }
                if let Some(usage) = usage {
                    self.usage.get_or_insert_with(Default::default).merge(usage);
                }
            }
            StreamEvent::Ping { cost } => {
                if let Some(cost) = parse_cost(cost.as_ref()) {
                    self.cost = Some(cost);
                }
            }
            StreamEvent::MessageStop => self.stopped = true,
            StreamEvent::ContentBlockStop { .. }
            | StreamEvent::Error { .. }
            | StreamEvent::Unknown => {}
        }
    }

    pub fn saw_terminal(&self) -> bool {
        self.stopped
    }

    fn set_block(&mut self, index: usize, builder: BlockBuilder) {
        while self.blocks.len() <= index {
            self.blocks.push(BlockBuilder::Ignored);
        }
        self.blocks[index] = builder;
    }

    pub fn text(&self) -> String {
        self.blocks
            .iter()
            .filter_map(|block| match block {
                BlockBuilder::Text(text) => Some(text.as_str()),
                _ => None,
            })
            .collect()
    }

    pub fn thinking(&self) -> String {
        self.blocks
            .iter()
            .filter_map(|block| match block {
                BlockBuilder::Thinking { thinking, .. } => Some(thinking.as_str()),
                _ => None,
            })
            .collect()
    }

    pub fn into_response(self, streamed_text: bool) -> MessagesResponse {
        let mut content = Vec::with_capacity(self.blocks.len());
        let mut raw_tool_input = HashMap::new();
        for block in self.blocks {
            match block {
                BlockBuilder::Text(text) if text.is_empty() => {}
                BlockBuilder::Text(text) => content.push(ContentBlock::Text { text }),
                BlockBuilder::Thinking {
                    thinking,
                    signature,
                } => content.push(ContentBlock::Thinking {
                    thinking,
                    signature,
                }),
                BlockBuilder::RedactedThinking(data) => {
                    content.push(ContentBlock::RedactedThinking { data })
                }
                BlockBuilder::ToolUse { id, name, json } => {
                    raw_tool_input.insert(id.clone(), json.clone());
                    content.push(ContentBlock::ToolUse {
                        id,
                        name,
                        input: serde_json::from_str(&json)
                            .unwrap_or_else(|_| Value::Object(Default::default())),
                    });
                }
                BlockBuilder::Ignored => {}
            }
        }
        MessagesResponse {
            id: self.id,
            model: self.model,
            content,
            stop_reason: self.stop_reason,
            usage: self.usage,
            cost: self.cost.map(Value::from),
            streamed_text,
            raw_tool_input,
        }
    }
}
