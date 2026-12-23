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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub codec: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub frame: Option<String>,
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
    #[serde(default)]
    pub codec: Option<String>,
    #[serde(default)]
    pub frame: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SegmentCheckRequest {
    pub model: String,
    pub segments: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub frame: Option<String>,
}

impl SegmentCheckRequest {
    pub fn body(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct SegmentCheckReply {
    pub present: Vec<String>,
    pub missing: Vec<String>,
    pub hits: u64,
    pub total: u64,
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

pub fn post_segment_check(
    endpoint: &DecisionsEndpoint,
    body: &Value,
    timeout: Duration,
) -> Result<SegmentCheckReply, CompletionError> {
    let check = endpoint.sibling("segments/check");
    let text = post_whole(&check, body, timeout)?.into_body_for(&check, "segment check")?;
    serde_json::from_str(&text).map_err(|error| {
        CompletionError::InvalidResponse(format!("unreadable segment check reply: {error}: {text}"))
    })
}
