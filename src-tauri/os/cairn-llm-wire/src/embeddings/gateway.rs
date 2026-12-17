use std::time::Duration;

use serde::Deserialize;
use serde_json::{json, Value};

use crate::CompletionError;

#[derive(Clone)]
pub struct GatewayEmbedEndpoint {
    pub provider_name: String,
    pub backend_key: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
}

impl std::fmt::Debug for GatewayEmbedEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GatewayEmbedEndpoint")
            .field("provider_name", &self.provider_name)
            .field("backend_key", &self.backend_key)
            .field("url", &self.url)
            .field("headers", &super::redacted(&self.headers))
            .finish()
    }
}

// WHY: the gateway accepts `dims` and never reads it.
pub fn build_body(texts: &[String], input_type: &str) -> Value {
    json!({
        "texts": texts,
        "input_type": input_type,
    })
}

pub fn post_gateway_embed(
    endpoint: &GatewayEmbedEndpoint,
    body: Value,
    timeout: Duration,
) -> Result<GatewayEmbedResponse, CompletionError> {
    let text = super::post(
        &endpoint.provider_name,
        "embed",
        &endpoint.url,
        &endpoint.headers,
        &body,
        timeout,
        |_| None,
        None,
    )?;
    read(&text)
}

pub fn read(text: &str) -> Result<GatewayEmbedResponse, CompletionError> {
    serde_json::from_str(text).map_err(|error| {
        let shown: String = text.chars().take(400).collect();
        CompletionError::InvalidResponse(format!(
            "unreadable embed gateway reply: {error}: {shown}"
        ))
    })
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct GatewayEmbedResponse {
    pub embeddings: Vec<Vec<f32>>,
    pub model: String,
    pub dims: u32,
    #[serde(default)]
    pub input_tokens: Option<u64>,
}
