use std::collections::BTreeSet;

use serde::Deserialize;
use serde_json::Value;

use super::http::{self, Inputs, JsonTemplate};
use super::{ProviderDecl, Slot, NOT_SUPPORTED_YET};
use crate::provider_options::ProviderOption;

#[derive(Debug, Clone, PartialEq)]
pub struct McpBinding {
    pub server: String,
    pub tool: String,
    arguments: JsonTemplate,
    pub result: McpResult,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpResult {
    Text,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BindingFile {
    server: String,
    tool: String,
    #[serde(default)]
    arguments: Option<serde_yaml::Value>,
    result: String,
}

pub(super) fn parse(
    slot: Slot,
    options: &[ProviderOption],
    servers: &BTreeSet<String>,
    body: serde_yaml::Value,
) -> Result<McpBinding, String> {
    // WHY: web search maps only an HTTP response to ranked results (cairn-core
    // `search::web`), so a tool binding would install and never run.
    if matches!(slot, Slot::WebSearch) {
        return Err(format!(
            "adapter `mcp` for `web-search` is {NOT_SUPPORTED_YET}: it serves the markdown slots"
        ));
    }
    let file: BindingFile =
        serde_yaml::from_value(body).map_err(|e| format!("adapter `mcp`: {e}"))?;
    if !servers.contains(&file.server) {
        return Err(format!(
            "adapter `mcp` names server `{}`, which this pack's `mcp.yaml` does not declare",
            file.server
        ));
    }
    if file.tool.trim().is_empty() {
        return Err("adapter `mcp` needs a `tool`".to_string());
    }
    let arguments = match file.arguments {
        Some(value @ serde_yaml::Value::Mapping(_)) => http::json_template(slot, options, value)?,
        Some(_) => return Err("adapter `mcp`: `arguments` must be a mapping".to_string()),
        None => JsonTemplate::empty_object(),
    };
    let result = match file.result.as_str() {
        "text" => McpResult::Text,
        form @ "structured" => {
            return Err(format!(
                "adapter `mcp`: `result: {form}` is {NOT_SUPPORTED_YET}"
            ))
        }
        other => return Err(format!("adapter `mcp`: unknown `result: {other}` (text)")),
    };
    Ok(McpBinding {
        server: file.server,
        tool: file.tool,
        arguments,
        result,
    })
}

pub fn arguments(provider: &ProviderDecl, binding: &McpBinding, inputs: &Inputs<'_>) -> Value {
    http::resolve_json(&provider.options, &binding.arguments, inputs)
}
