//! Building a System One segment: content the server tokenizes and caches
//! once, answered with an id a request's state can name.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::decisions::http::{post_whole, DecisionsEndpoint};
use crate::CompletionError;

/// One segment to build. `path` names the content to the model (a file's
/// path, under the server's default frame); empty sends none.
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

/// The built segment: its id, and what building it took. `built` is false
/// when the server already held it.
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

/// Build one segment on the deployment whose decision URL is `endpoint`'s,
/// at its `segments` sibling. `body` is a [`SegmentRequest::body`].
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
