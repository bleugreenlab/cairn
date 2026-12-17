pub mod discovery;
pub mod wire;

#[cfg(test)]
mod tests;

use std::time::Duration;

use serde_json::{json, Map, Value};

use crate::{http, merge_extras, ImageWireError, ImagesEndpoint};
use wire::ImagesResponse;

pub const API_BASE: &str = "https://openrouter.ai/api/v1";

pub const CORE_KEYS: &[&str] = &[
    "model",
    "prompt",
    "n",
    "size",
    "aspect_ratio",
    "input_references",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Generation<'a> {
    pub model: &'a str,
    pub prompt: &'a str,
    pub n: u32,
    pub aspect_ratio: Option<String>,
    pub size: Option<String>,
    pub input_references: Vec<String>,
}

pub fn build_body(
    generation: &Generation<'_>,
    extras: &Map<String, Value>,
) -> Result<Value, ImageWireError> {
    let mut core = Map::new();
    core.insert("model".into(), json!(generation.model));
    core.insert("prompt".into(), json!(generation.prompt));
    if generation.n > 1 {
        core.insert("n".into(), json!(generation.n));
    }
    if let Some(aspect_ratio) = &generation.aspect_ratio {
        core.insert("aspect_ratio".into(), json!(aspect_ratio));
    }
    if let Some(size) = &generation.size {
        core.insert("size".into(), json!(size));
    }
    if !generation.input_references.is_empty() {
        core.insert(
            "input_references".into(),
            Value::Array(
                generation
                    .input_references
                    .iter()
                    .map(|url| json!({"type": "image_url", "image_url": {"url": url}}))
                    .collect(),
            ),
        );
    }
    merge_extras(core, extras, CORE_KEYS).map(Value::Object)
}

pub fn post_images(
    endpoint: &ImagesEndpoint,
    body: &Value,
    timeout: Duration,
) -> Result<ImagesResponse, ImageWireError> {
    let request = http::client(timeout)?
        .post(endpoint.url("images"))
        .headers(http::header_map(endpoint)?)
        .json(body);
    let text = http::send(request, &endpoint.provider_name)?;
    read(&text)
}

pub fn read(text: &str) -> Result<ImagesResponse, ImageWireError> {
    http::read(text, "OpenRouter image reply")
}
