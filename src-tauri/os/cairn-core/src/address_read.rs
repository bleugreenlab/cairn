use cairn_common::read::{ReadBatchEnvelope, SegmentKind};
use cairn_uri::{delegate_thread_descendant, parse_uri};
use serde::Serialize;
use serde_json::json;

use crate::callback::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AddressReadError {
    NotAnAddress(String),
    Failed(String),
}

impl std::fmt::Display for AddressReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotAnAddress(message) | Self::Failed(message) => f.write_str(message),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AddressRead {
    pub uri: String,
    pub body: String,
    pub affordances: Vec<String>,
    pub failed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub continuation: Option<String>,
}

fn gate(uri: &str) -> Result<&str, AddressReadError> {
    let target = uri.trim();
    let translated = cairn_uri::legacy::translate(target);
    let canonical = translated
        .as_ref()
        .map_or(target, |redirect| redirect.uri.as_str());
    let identity = canonical.split(['?', '#']).next().unwrap_or_default();
    let resolves = target.starts_with("cairn://")
        && parse_uri(identity)
            .and_then(|resource| delegate_thread_descendant(resource).ok())
            .is_some();
    if resolves {
        Ok(target)
    } else {
        Err(AddressReadError::NotAnAddress(format!(
            "{target}: the Read pane reads cairn:// addresses, and this one names nothing"
        )))
    }
}

pub async fn read_address(orch: &Orchestrator, uri: &str) -> Result<AddressRead, AddressReadError> {
    let target = gate(uri)?;
    let request = McpCallbackRequest {
        tool: "read_batch".to_string(),
        payload: json!({ "paths": [target], "include_bodies": true }),
        ..Default::default()
    };
    let output = orch
        .callbacks()
        .dispatch_tool(orch, &request)
        .await
        .into_inner();
    let envelope: ReadBatchEnvelope = serde_json::from_str(&output.content).map_err(|error| {
        AddressReadError::Failed(format!(
            "the read of {target} returned no envelope: {error}"
        ))
    })?;
    let failed = envelope
        .segments
        .first()
        .is_some_and(|segment| segment.kind == SegmentKind::Error);
    let continuation = envelope
        .segments
        .first()
        .and_then(|segment| segment.continuation.clone());
    let mut body = envelope
        .bodies
        .and_then(|bodies| bodies.into_iter().next())
        .unwrap_or(envelope.text);
    if let Some(redirect) = cairn_uri::legacy::translate(target) {
        let notice = redirect.from.notice();
        if !body.starts_with(notice) {
            body = format!("{notice}\n{body}");
        }
    }
    let affordances = envelope
        .affordances
        .into_iter()
        .map(|affordance| affordance.block)
        .filter(|block| !block.is_empty() && !body.contains(block.as_str()))
        .collect();
    Ok(AddressRead {
        uri: target.to_string(),
        body,
        affordances,
        failed,
        continuation,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_resolving_cairn_addresses_pass_the_gate() {
        for uri in [
            "cairn://p/cairn/42",
            " cairn://p/cairn/general/todos?limit=5 ",
        ] {
            assert!(gate(uri).is_ok(), "{uri}");
        }
        for uri in [
            "file:src/lib.rs",
            "cairn://nope",
            "cairn://p/cairn/design-review/procedures",
        ] {
            assert!(
                matches!(gate(uri), Err(AddressReadError::NotAnAddress(_))),
                "{uri}"
            );
        }
    }
}
