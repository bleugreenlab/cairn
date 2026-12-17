use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::decisions::http::{post_whole, DecisionsEndpoint};
use crate::CompletionError;

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SegmentRequest {
    pub model: String,
    pub content: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub path: String,
}

impl SegmentRequest {
    pub fn body(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SegmentReply {
    pub segment: String,
    #[serde(default)]
    pub tokens: Option<i64>,
    #[serde(default)]
    pub bytes: Option<i64>,
    #[serde(default)]
    pub built: bool,
}

pub fn post_segment(
    endpoint: &DecisionsEndpoint,
    body: &Value,
    timeout: Duration,
) -> Result<SegmentReply, CompletionError> {
    let segments = endpoint.sibling("segments");
    let text = post_whole(&segments, body, timeout)?.into_body_for(&segments, "segment build")?;
    serde_json::from_str(&text).map_err(|error| {
        CompletionError::InvalidResponse(format!("unreadable segment reply: {error}: {text}"))
    })
}
