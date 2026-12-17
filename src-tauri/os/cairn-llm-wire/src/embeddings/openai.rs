use std::time::Duration;

use serde::Deserialize;
use serde_json::{json, Value};

use crate::withdrawal::Withdrawal;
use crate::CompletionError;

#[derive(Clone)]
pub struct EmbeddingsEndpoint {
    pub provider_name: String,
    pub backend_key: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub extras: serde_json::Map<String, Value>,
    pub withdrawal: Option<Withdrawal>,
}

impl std::fmt::Debug for EmbeddingsEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EmbeddingsEndpoint")
            .field("provider_name", &self.provider_name)
            .field("backend_key", &self.backend_key)
            .field("url", &self.url)
            .field("headers", &super::redacted(&self.headers))
            .field("extras", &self.extras)
            .field("withdrawal", &self.withdrawal)
            .finish()
    }
}

pub fn build_body(
    model: &str,
    input: &[String],
    dimensions: Option<u32>,
    input_type: Option<&str>,
) -> Value {
    let mut body = json!({
        "model": model,
        "input": input,
        "encoding_format": "float",
    });
    if let Some(dimensions) = dimensions {
        body["dimensions"] = json!(dimensions);
    }
    if let Some(input_type) = input_type {
        body["input_type"] = json!(input_type);
    }
    body
}

fn hint(status: u16) -> Option<&'static str> {
    matches!(status, 404 | 501).then_some("is this an embedding model?")
}

pub fn post_embeddings(
    endpoint: &EmbeddingsEndpoint,
    body: Value,
    timeout: Duration,
) -> Result<EmbeddingsResponse, CompletionError> {
    let text = super::post(
        &endpoint.provider_name,
        "embeddings",
        &endpoint.url,
        &endpoint.headers,
        &body,
        timeout,
        hint,
        endpoint.withdrawal.as_ref(),
    )?;
    read(&text)
}

pub fn read(text: &str) -> Result<EmbeddingsResponse, CompletionError> {
    serde_json::from_str(text).map_err(|error| {
        let shown: String = text.chars().take(400).collect();
        CompletionError::InvalidResponse(format!("unreadable embeddings reply: {error}: {shown}"))
    })
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct EmbeddingsResponse {
    pub data: Vec<Embedding>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub usage: Option<EmbeddingsUsage>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Embedding {
    pub index: u32,
    pub embedding: Vec<f32>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct EmbeddingsUsage {
    #[serde(default)]
    pub prompt_tokens: Option<u64>,
    #[serde(default)]
    pub total_tokens: Option<u64>,
    #[serde(default)]
    pub cost: Option<f64>,
}
