use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub mod agy_acp;
pub mod anthropic_messages;
pub mod claude_stream;
pub mod codex_app_server;
pub mod decisions;
pub mod embeddings;
pub mod openai_compat;
pub mod openai_responses;
pub mod refusal;
pub mod repair;
pub mod replay;
pub mod schema_order;
pub mod stream;
mod stream_end;
pub mod systemone;
pub mod tool_defs;
pub mod withdrawal;

pub use refusal::{ProviderRefusal, ProviderRefusalKind};
pub use replay::{MessageContent, MessageImage, ReplayEvent, ToolUseInfo};
pub use stream_end::require_terminal_event;
pub use tool_defs::{cairn_tool_definitions, ToolDefinition};

#[derive(Debug, Clone, Default)]
pub struct GenerationConfig {
    pub reasoning_effort: Option<String>,
    pub max_thinking_tokens: Option<i32>,
    pub output_schema: Option<Value>,
    pub tools: Vec<ToolDefinition>,
}

pub const CHARS_PER_TOKEN: i64 = 4;

pub const PROTECT_RECENT_MESSAGES: usize = 8;

const CONTEXT_FIT_FRACTION: f64 = 0.75;

pub fn context_fit_budget(context_window: i64) -> i64 {
    ((context_window as f64) * CONTEXT_FIT_FRACTION) as i64
}

pub fn merge_extras(body: &mut Value, extras: &serde_json::Map<String, Value>) {
    if let Some(fields) = body.as_object_mut() {
        for (key, value) in extras {
            fields.entry(key.clone()).or_insert_with(|| value.clone());
        }
    }
}

pub fn upstream_error_detail(body: &str) -> String {
    serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|parsed| {
            if let Some(sentence) = parsed.get("error").and_then(Value::as_str) {
                return Some(sentence.to_string());
            }
            let error = parsed.get("error").unwrap_or(&parsed);
            error
                .get("message")
                .or_else(|| parsed.get("detail"))
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .filter(|message| !message.trim().is_empty())
        .unwrap_or_else(|| body.to_string())
}

// WHY: Cairn's gateway sends `Retry-After` only as delta-seconds, so an
// HTTP-date is deliberately not parsed.
pub(crate) fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    let value = headers.get(reqwest::header::RETRY_AFTER)?.to_str().ok()?;
    value.trim().parse::<u64>().ok().map(Duration::from_secs)
}

pub struct TurnToolCall {
    pub id: String,
    pub name: String,
    pub arguments: String,
}

// WHY: stored transcripts and the frontend token rollup read these exact keys,
// so the names are fixed and every key is emitted, nulls included.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TurnUsage {
    #[serde(default)]
    pub prompt_tokens: Option<i32>,
    #[serde(default)]
    pub completion_tokens: Option<i32>,
    #[serde(default)]
    pub total_tokens: Option<i32>,
    #[serde(default)]
    pub reasoning_tokens: Option<i32>,
    #[serde(default)]
    pub prompt_tokens_details: Option<Value>,
    #[serde(default)]
    pub completion_tokens_details: Option<Value>,
    #[serde(default)]
    pub cost: Option<f64>,
    #[serde(default)]
    pub cost_details: Option<Value>,
}

impl TurnUsage {
    pub fn from_anthropic(
        input_tokens: Option<i32>,
        output_tokens: Option<i32>,
        cache_read: Option<i32>,
        cache_creation: Option<i32>,
        cost: Option<f64>,
    ) -> Self {
        let prompt_tokens = input_tokens.map(|input| {
            input
                .saturating_add(cache_read.unwrap_or(0))
                .saturating_add(cache_creation.unwrap_or(0))
        });
        let prompt_tokens_details = (cache_read.is_some() || cache_creation.is_some()).then(|| {
            let mut details = serde_json::Map::new();
            if let Some(cache_read) = cache_read {
                details.insert("cached_tokens".to_string(), Value::from(cache_read));
            }
            if let Some(cache_creation) = cache_creation {
                details.insert(
                    "cache_write_tokens".to_string(),
                    Value::from(cache_creation),
                );
            }
            Value::Object(details)
        });
        Self {
            prompt_tokens,
            completion_tokens: output_tokens,
            total_tokens: match (prompt_tokens, output_tokens) {
                (None, None) => None,
                (prompt, completion) => {
                    Some(prompt.unwrap_or(0).saturating_add(completion.unwrap_or(0)))
                }
            },
            reasoning_tokens: None,
            prompt_tokens_details,
            completion_tokens_details: None,
            cost,
            cost_details: None,
        }
    }

    pub fn from_responses(
        input_tokens: Option<i32>,
        output_tokens: Option<i32>,
        total_tokens: Option<i32>,
        input_tokens_details: Option<Value>,
        output_tokens_details: Option<Value>,
        cost: Option<f64>,
    ) -> Self {
        let reasoning_tokens = output_tokens_details.as_ref().and_then(|details| {
            details
                .get("reasoning_tokens")
                .and_then(Value::as_i64)
                .map(|tokens| tokens as i32)
        });
        Self {
            prompt_tokens: input_tokens,
            completion_tokens: output_tokens,
            total_tokens: total_tokens.or_else(|| match (input_tokens, output_tokens) {
                (None, None) => None,
                (input, output) => Some(input.unwrap_or(0).saturating_add(output.unwrap_or(0))),
            }),
            reasoning_tokens,
            prompt_tokens_details: input_tokens_details,
            completion_tokens_details: output_tokens_details,
            cost,
            cost_details: None,
        }
    }
}

pub struct Generation<M> {
    pub assistant_message: M,
    pub assistant_text: String,
    pub tool_calls: Vec<TurnToolCall>,
    pub reasoning_details: Option<Value>,
    pub usage: Option<TurnUsage>,
    pub finish_reason: Option<String>,
    pub generation_id: Option<String>,
    pub response_model: Option<String>,
    pub streamed_text: bool,
    pub malformed_tool_call: Option<String>,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum CompletionError {
    #[error("backend does not support one-shot completions")]
    BackendUnavailable,
    #[error("completion timed out")]
    Timeout,
    #[error("completion request is invalid: {0}")]
    InvalidRequest(String),
    #[error("completion provider failed: {0}")]
    Upstream(String),
    #[error("completion provider failed: {message}")]
    Http {
        status: u16,
        message: String,
        retry_after: Option<Duration>,
    },
    #[error("completion provider failed: {0}")]
    Unreachable(String),
    #[error("completion response was invalid: {0}")]
    InvalidResponse(String),
    #[error("{0}")]
    ContextExceeded(String),
    #[error("{0}")]
    Stream(String),
    #[error("{0}")]
    Withdrawn(String),
    #[error("the server no longer holds segments {}", if missing.is_empty() { "(unnamed)".to_string() } else { missing.join(", ") })]
    SegmentsMissing {
        missing: Vec<String>,
        usage: Option<systemone::wire::SystemOneUsage>,
    },
    #[error("{0}")]
    NotServed(String),
}

impl CompletionError {
    pub fn withdrawn(provider_name: &str) -> Self {
        Self::Withdrawn(format!(
            "{provider_name} cut this call off because the deployment it went to is being stopped; sent again, it goes wherever the model is served next"
        ))
    }

    pub fn is_transient(&self) -> bool {
        match self {
            Self::Timeout | Self::Unreachable(_) | Self::Withdrawn(_) => true,
            Self::Http { status, .. } => {
                matches!(status, 408 | 429 | 500 | 502 | 503 | 504 | 507)
            }
            _ => false,
        }
    }

    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::Http { retry_after, .. } => *retry_after,
            _ => None,
        }
    }

    pub fn into_stream_text(self) -> String {
        match self {
            Self::Stream(text) | Self::Http { message: text, .. } => text,
            other => other.to_string(),
        }
    }
}
