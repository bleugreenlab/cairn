use serde_json::Value;

use super::event::ClaudeEvent;

pub const CORE_VERBS: [&str; 4] = [
    "mcp__cairn__read",
    "mcp__cairn__search",
    "mcp__cairn__write",
    "mcp__cairn__run",
];

pub const STRUCTURED_OUTPUT: &str = "StructuredOutput";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpServerStatus {
    pub name: String,
    pub status: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Init {
    pub session_id: Option<String>,
    pub model: Option<String>,
    pub claude_code_version: Option<String>,
    pub tools: Vec<String>,
    pub mcp_servers: Vec<McpServerStatus>,
}

impl Init {
    pub fn of(event: &ClaudeEvent) -> Option<Self> {
        match event {
            ClaudeEvent::System {
                subtype,
                session_id,
                data,
            } if subtype == "init" => {
                let mut init = Self::from_data(data);
                if !session_id.is_empty() {
                    init.session_id = Some(session_id.clone());
                }
                Some(init)
            }
            _ => None,
        }
    }

    pub fn from_data(data: &Value) -> Self {
        let text = |name: &str| {
            data.get(name)
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .map(str::to_string)
        };
        Self {
            session_id: text("session_id"),
            model: text("model"),
            claude_code_version: text("claude_code_version"),
            tools: data
                .get("tools")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
            mcp_servers: data
                .get("mcp_servers")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|server| {
                    Some(McpServerStatus {
                        name: server.get("name")?.as_str()?.to_string(),
                        status: server
                            .get("status")
                            .and_then(Value::as_str)
                            .map(str::to_string),
                    })
                })
                .collect(),
        }
    }

    pub fn mcp_server_statuses(&self, name: &str) -> Vec<Option<&str>> {
        self.mcp_servers
            .iter()
            .filter(|server| server.name == name)
            .map(|server| server.status.as_deref())
            .collect()
    }
}

pub fn missing_core_verbs(init: &Init) -> Vec<&'static str> {
    CORE_VERBS
        .into_iter()
        .filter(|verb| !init.tools.iter().any(|tool| tool == verb))
        .collect()
}

// WHY: launches pass `--tools ""`, so only built-ins appear, and
// `StructuredOutput` is the `--json-schema` answer channel.
pub fn builtin_tools(init: &Init) -> Vec<&str> {
    init.tools
        .iter()
        .map(String::as_str)
        .filter(|tool| !tool.starts_with("mcp__") && *tool != STRUCTURED_OUTPUT)
        .collect()
}
