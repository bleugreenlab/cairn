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

fn replayable(mut schema: Value) -> Value {
    if let Some(properties) = schema["properties"].as_object_mut() {
        properties.insert(
            "from".into(),
            json!({ "type": "string", "description": "Send a recorded call again, by its address (cairn:~/calls/12), in place of the list." }),
        );
        properties.insert(
            "patch".into(),
            json!({
                "type": "array",
                "description": "With from: text edits to what it sends, keys included.",
                "items": {
                    "type": "object",
                    "required": ["old_string", "new_string"],
                    "properties": {
                        "old_string": { "type": "string" },
                        "new_string": { "type": "string" },
                        "replace_all": { "type": "boolean" },
                        "item": { "type": "integer" }
                    }
                }
            }),
        );
        properties.insert(
            "drop".into(),
            json!({ "type": "array", "items": { "type": "integer" } }),
        );
        properties.insert(
            "only".into(),
            json!({ "description": "With from: \"failed\", \"all\", or item numbers from 0." }),
        );
    }
    schema
}

const COMMIT_MSG: &str = "Commits the tracked changes this call makes. \"^\" commits with the previous commit's description, always as a new commit.";

pub fn cairn_tool_definitions() -> Vec<ToolDefinition> {
    // WHY: Anthropic Messages requires an object-typed `input_schema` at the
    // root of every tool.
    vec![
        ToolDefinition::new(
            "read",
            "Read ordered paths, or pass js for an in-process async JavaScript or TypeScript body with read-only Cairn bindings.",
            replayable(json!({
                "type": "object",
                "properties": {
                    "paths": { "type": "array", "items": { "type": "string" }, "minItems": 1 },
                    "js": { "type": "string", "minLength": 1 },
                    "path": { "type": "string" },
                    "offset": { "type": "integer" },
                    "limit": { "type": "integer" }
                }
            })),
        ),
        ToolDefinition::new(
            "search",
            "Find things whose address you do not hold. Each item takes one of `query` (words, ranked), `pattern` (regex over files, every match), `ast` (code structure, every match) or `glob` (files by name). Hits are addresses that read opens.",
            replayable(json!({
                "type": "object",
                "properties": {
                    "items": {
                        "type": "array",
                        "minItems": 1,
                        "items": {
                            "type": "object",
                            "properties": {
                                "query": { "type": "string" },
                                "pattern": { "type": "string" },
                                "ast": { "type": "string" },
                                "scope": { "type": "string" },
                                "path": { "type": "string" },
                                "glob": { "type": "string" },
                                "revision": { "type": "string" },
                                "output_mode": { "type": "string" },
                                "limit": { "type": "integer" }
                            }
                        }
                    }
                }
            })),
        ),
        ToolDefinition::new(
            "write",
            "Apply ordered file/resource mutations. Include commit_msg when touching files.",
            replayable(json!({
                "type": "object",
                "properties": {
                    "changes": { "type": "array", "items": { "type": "object" }, "minItems": 1 },
                    "commit_msg": { "type": "string", "description": COMMIT_MSG },
                    "preview": { "type": "boolean" },
                    "atomic": { "type": "boolean" }
                }
            })),
        ),
        ToolDefinition::new(
            "run",
            "Execute an ordered batch, replay a recorded batch with from, or pass js for a bounded in-process JavaScript or TypeScript body with Cairn tool bindings.",
            replayable(json!({
                "type": "object",
                "properties": {
                    "commands": { "type": "array", "items": { "type": "object" }, "minItems": 1 },
                    "js": { "type": "string", "minLength": 1 },
                    "commit_msg": { "type": "string", "description": COMMIT_MSG },
                    "sequential": { "type": "boolean" },
                    "stop_on_error": { "type": "boolean" }
                }
            })),
        ),
    ]
}
