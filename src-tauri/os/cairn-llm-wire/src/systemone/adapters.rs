use std::time::Duration;

use serde::Deserialize;
use serde_json::{json, Value};

use crate::decisions::http::{get_whole, post_whole, DecisionsEndpoint, WholeReply};
use crate::CompletionError;

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct AdapterListing {
    pub discovered: Vec<DiscoveredAdapter>,
    pub resident: Vec<ResidentAdapter>,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct DiscoveredAdapter {
    pub name: String,
    pub path: String,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct ResidentAdapter {
    pub model: String,
    pub name: String,
    pub path: String,
    pub fingerprint: String,
    pub ranks: Value,
    pub layers: Value,
    pub nbytes: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct AdapterReload {
    pub evicted: Value,
    pub discovered: Vec<DiscoveredAdapter>,
    pub resident: Vec<ResidentAdapter>,
}

pub fn list_adapters(
    endpoint: &DecisionsEndpoint,
    timeout: Duration,
) -> Result<AdapterListing, CompletionError> {
    let adapters = endpoint.sibling("adapters");
    let reply = get_whole(&adapters, timeout)?;
    decode(reply.into_body_for(&adapters, "adapter listing")?)
}

pub fn reload_adapters(
    endpoint: &DecisionsEndpoint,
    name: Option<&str>,
    timeout: Duration,
) -> Result<AdapterReload, CompletionError> {
    let reload = endpoint.sibling("adapters/reload");
    let body = match name {
        Some(name) => json!({ "name": name }),
        None => json!({}),
    };
    let reply = post_whole(&reload, &body, timeout)?;
    if let Some(refusal) = not_served(&reload, &reply) {
        return Err(refusal);
    }
    decode(reply.into_body_for(&reload, "adapter reload")?)
}

fn not_served(endpoint: &DecisionsEndpoint, reply: &WholeReply) -> Option<CompletionError> {
    matches!(reply.status.as_u16(), 404 | 405).then(|| {
        CompletionError::NotServed(format!(
            "{} does not serve POST {} (HTTP {}); its adapters reload only when the server restarts",
            endpoint.provider_name,
            endpoint.url,
            reply.status.as_u16()
        ))
    })
}

fn decode<T: for<'de> Deserialize<'de>>(text: String) -> Result<T, CompletionError> {
    serde_json::from_str(&text).map_err(|error| {
        CompletionError::InvalidResponse(format!("unreadable adapter reply: {error}: {text}"))
    })
}
