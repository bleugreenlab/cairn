use serde_json::{json, Value};

#[derive(Debug, Clone, PartialEq)]
pub struct ToolDefinition {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
}

impl ToolDefinition {
    pub fn new(
        name: impl Into<String>,
        description: impl Into<String>,
        input_schema: Value,
    ) -> Self {
        Self {
            name: name.into(),
            description: description.into(),
            input_schema,
        }
    }
}

pub fn cairn_tool_definitions() -> Vec<ToolDefinition> {
    // WHY: Anthropic Messages requires an object-typed `input_schema` at the
    // root of every tool.
    vec![
        ToolDefinition::new(
            "read",
            "Read ordered paths, or pass js for an in-process async JavaScript or TypeScript body with read-only Cairn bindings.",
            json!({
                "type": "object",
                "properties": {
                    "paths": { "type": "array", "items": { "type": "string" }, "minItems": 1 },
                    "js": { "type": "string", "minLength": 1 },
                    "path": { "type": "string" },
                    "offset": { "type": "integer" },
                    "limit": { "type": "integer" }
                }
            }),
        ),
        ToolDefinition::new(
            "write",
            "Apply ordered file/resource mutations. Include commit_msg when touching files.",
            json!({
                "type": "object",
                "required": ["changes"],
                "properties": {
                    "changes": { "type": "array", "items": { "type": "object" }, "minItems": 1 },
                    "commit_msg": { "type": "string" },
                    "preview": { "type": "boolean" },
                    "atomic": { "type": "boolean" }
                }
            }),
        ),
        ToolDefinition::new(
            "run",
            "Execute an ordered batch, replay a recorded batch with from, or pass js for a bounded in-process JavaScript or TypeScript body with Cairn tool bindings.",
            json!({
                "type": "object",
                "properties": {
                    "commands": { "type": "array", "items": { "type": "object" }, "minItems": 1 },
                    "from": { "type": "string" },
                    "js": { "type": "string", "minLength": 1 },
                    "commit_msg": { "type": "string" },
                    "sequential": { "type": "boolean" },
                    "stop_on_error": { "type": "boolean" }
                }
            }),
        ),
    ]
}
