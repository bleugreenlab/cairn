use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use cairn_models_types::catalog::{VerbKind, Wire};
use serde_json::{Map, Value};

pub use crate::relay::RelayBody;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RelayDoor {
    ChatCompletions,
    Completions,
    Responses,
    Embeddings,
    SystemOne,
}

impl RelayDoor {
    pub fn path(self) -> &'static str {
        match self {
            Self::ChatCompletions => "chat/completions",
            Self::Completions => "completions",
            Self::Responses => "responses",
            Self::Embeddings => "embeddings",
            Self::SystemOne => "systemone",
        }
    }

    pub fn verb(self) -> VerbKind {
        match self {
            Self::Embeddings => VerbKind::Embed,
            Self::SystemOne => VerbKind::Decide,
            _ => VerbKind::Complete,
        }
    }

    pub fn wire(self) -> Wire {
        match self {
            Self::ChatCompletions | Self::Completions => Wire::OpenAiChatCompletions,
            Self::Responses => Wire::OpenAiResponses,
            Self::Embeddings => Wire::OpenAiEmbeddings,
            Self::SystemOne => Wire::SystemOne,
        }
    }

    pub fn answered_over(self, wire: Wire) -> bool {
        match self {
            Self::SystemOne => wire == Wire::SystemOne,
            _ => true,
        }
    }

    pub fn answers_whole(self) -> bool {
        matches!(self, Self::Embeddings | Self::SystemOne)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::ChatCompletions => "chat",
            Self::Completions => "completions",
            Self::Responses => "responses",
            Self::Embeddings => "embeddings",
            Self::SystemOne => "systemone",
        }
    }

    pub fn parse(door: &str) -> Option<Self> {
        [
            Self::ChatCompletions,
            Self::Completions,
            Self::Responses,
            Self::Embeddings,
            Self::SystemOne,
        ]
        .into_iter()
        .find(|candidate| candidate.as_str() == door)
    }

    pub fn whole_only_refusal(self) -> String {
        match self {
            Self::Embeddings => {
                "embeddings are answered whole; a stream cannot be asked for".to_string()
            }
            door => format!(
                "/v1/{} is answered whole; a stream cannot be asked for",
                door.path()
            ),
        }
    }

    fn streams_usage_chunks(self) -> bool {
        matches!(self, Self::ChatCompletions | Self::Completions)
    }
}

#[derive(Clone)]
pub struct RelayRoute {
    pub base_url: String,
    pub headers: Vec<(String, String)>,
    pub backend_key: String,
    pub provider_name: String,
    pub sent_model: String,
    pub reply_model: Option<String>,
    pub account_id: Option<String>,
    pub withdrawal: Option<crate::wire::withdrawal::Withdrawal>,
}

impl RelayRoute {
    pub fn url(&self, door: RelayDoor) -> String {
        format!("{}/{}", self.base_url.trim_end_matches('/'), door.path())
    }
}

impl std::fmt::Debug for RelayRoute {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RelayRoute")
            .field("base_url", &self.base_url)
            .field(
                "headers",
                &self
                    .headers
                    .iter()
                    .map(|(name, _)| format!("{name}: <redacted>"))
                    .collect::<Vec<_>>(),
            )
            .field("backend_key", &self.backend_key)
            .field("provider_name", &self.provider_name)
            .field("sent_model", &self.sent_model)
            .field("reply_model", &self.reply_model)
            .field("account_id", &self.account_id)
            .field("withdrawal", &self.withdrawal)
            .finish()
    }
}

pub struct RelayCall {
    pub door: RelayDoor,
    pub route: RelayRoute,
    pub body: Map<String, Value>,
    pub cancel: Arc<AtomicBool>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct RelayUsage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cached_tokens: Option<u64>,
    pub cost: Option<f64>,
    pub upstream_request_id: Option<String>,
    pub bytes: u64,
}

pub struct Relayed {
    pub status: u16,
    // WHY: content-length is dropped because the usage tap may shorten a streamed body.
    pub headers: Vec<(String, String)>,
    pub body: RelayBody,
    pub stream: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelayError {
    InvalidRequest(String),
    Unreachable(String),
    Withdrawn(String),
}

impl std::fmt::Display for RelayError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidRequest(message)
            | Self::Unreachable(message)
            | Self::Withdrawn(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for RelayError {}

pub trait Relay: Send + Sync {
    fn relay(&self, call: RelayCall) -> Result<Relayed, RelayError>;
}

pub fn prepare_body(
    door: RelayDoor,
    sent_model: &str,
    mut body: Map<String, Value>,
) -> Result<PreparedBody, RelayError> {
    let stream = body.get("stream").and_then(Value::as_bool) == Some(true);
    if stream && door.answers_whole() {
        return Err(RelayError::InvalidRequest(door.whole_only_refusal()));
    }
    body.insert("model".into(), Value::String(sent_model.to_string()));
    let mut strip_usage_chunk = false;
    if stream && door.streams_usage_chunks() {
        let asked = body
            .get("stream_options")
            .and_then(|options| options.get("include_usage"))
            .and_then(Value::as_bool)
            == Some(true);
        if !asked {
            let options = body
                .entry("stream_options")
                .or_insert_with(|| Value::Object(Map::new()));
            if !options.is_object() {
                *options = Value::Object(Map::new());
            }
            if let Some(options) = options.as_object_mut() {
                options.insert("include_usage".into(), Value::Bool(true));
            }
            strip_usage_chunk = true;
        }
    }
    Ok(PreparedBody {
        body: Value::Object(body),
        stream,
        strip_usage_chunk,
    })
}

#[derive(Debug, Clone, PartialEq)]
pub struct PreparedBody {
    pub body: Value,
    pub stream: bool,
    pub strip_usage_chunk: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object(value: Value) -> Map<String, Value> {
        value.as_object().unwrap().clone()
    }

    #[test]
    fn only_the_model_changes_on_a_plain_request() {
        let body = object(serde_json::json!({
            "model": "big", "messages": [], "tools": [{"type": "function"}],
            "response_format": {"type": "json_object"}
        }));
        let prepared = prepare_body(RelayDoor::ChatCompletions, "served", body).unwrap();
        assert_eq!(
            prepared.body,
            serde_json::json!({
                "model": "served", "messages": [], "tools": [{"type": "function"}],
                "response_format": {"type": "json_object"}
            })
        );
        assert!(!prepared.stream);
        assert!(!prepared.strip_usage_chunk);
    }

    #[test]
    fn a_stream_asks_for_usage_only_when_the_client_did_not() {
        let body = object(serde_json::json!({"model": "m", "stream": true}));
        let prepared = prepare_body(RelayDoor::Completions, "m", body).unwrap();
        assert_eq!(
            prepared.body["stream_options"],
            serde_json::json!({"include_usage": true})
        );
        assert!(prepared.strip_usage_chunk);

        let body = object(serde_json::json!({
            "model": "m", "stream": true, "stream_options": {"include_usage": true}
        }));
        let prepared = prepare_body(RelayDoor::ChatCompletions, "m", body).unwrap();
        assert!(!prepared.strip_usage_chunk);

        let body = object(serde_json::json!({"model": "m", "stream": true}));
        let prepared = prepare_body(RelayDoor::Responses, "m", body).unwrap();
        assert!(prepared.body.get("stream_options").is_none());
        assert!(!prepared.strip_usage_chunk);
    }

    #[test]
    fn a_stream_is_refused_on_a_door_answered_whole() {
        for door in [RelayDoor::Embeddings, RelayDoor::SystemOne] {
            let body = object(serde_json::json!({"model": "m", "stream": true}));
            assert!(matches!(
                prepare_body(door, "m", body),
                Err(RelayError::InvalidRequest(_))
            ));
        }
    }
}
