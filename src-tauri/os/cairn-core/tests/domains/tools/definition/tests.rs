use cairn_core::tools::definition::ToolDefinition;
use serde_json::{json, Map, Value};

fn fields(value: Value) -> Map<String, Value> {
    value.as_object().unwrap().clone()
}

#[test]
fn patch_preserves_omitted_defaults_and_clears_explicit_null() {
    let tool = ToolDefinition::parse(fields(json!({
        "description": "A test tool",
        "command": "true",
        "defaults": {"timeout": "1s", "grants": [], "admission": {"memory": "1GiB"}}
    })))
    .unwrap();
    let revised = tool
        .patched(fields(json!({"defaults":{"admission":null}})))
        .unwrap();
    assert!(revised.defaults.admission.is_none());
    assert_eq!(revised.defaults.timeout, Some(1000));
    assert_eq!(revised.defaults.grants, Some(vec![]));
    assert!(revised
        .patched(fields(json!({"description":"Updated"})))
        .is_ok());
}

#[test]
fn an_executor_default_states_a_platform_and_never_a_machine() {
    let tool = |executor: Value| {
        ToolDefinition::parse(fields(json!({
            "description": "Tool",
            "command": "true",
            "defaults": {"executor": executor}
        })))
    };
    assert!(tool(json!({"os": "linux", "requiredToolchains": ["rust"]})).is_ok());
    let refused = tool(json!({"name": "bbs"})).unwrap_err();
    assert!(
        refused.contains("never names a machine") && refused.contains("{os:"),
        "{refused}"
    );
    let platform = tool(json!({"os": "macos"})).unwrap();
    assert!(platform
        .patched(fields(json!({"defaults": {"executor": {"name": "bbs"}}})))
        .is_err());
}

#[test]
fn body_switch_requires_explicit_clear_and_valid_interpreter() {
    let tool =
        ToolDefinition::parse(fields(json!({"description":"Tool", "command":"true"}))).unwrap();
    assert!(tool
        .patched(fields(json!({"code":"1", "interpreter":"js"})))
        .is_err());
    assert!(tool
        .patched(fields(
            json!({"command":null, "code":"1", "interpreter":"ruby"})
        ))
        .is_err());
    let revised = tool
        .patched(fields(
            json!({"command":null, "code":"1", "interpreter":"JS"}),
        ))
        .unwrap();
    assert_eq!(revised.interpreter.as_deref(), Some("javascript"));
}
