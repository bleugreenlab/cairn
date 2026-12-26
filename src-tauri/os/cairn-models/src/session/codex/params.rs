use cairn_domain::Model;
use serde_json::Value;

use crate::interface::rewind::CodexHistoryMode;
use crate::interface::session::{ApprovalMode, CodexNativeTools, CodexToolScope};

// WHY: from 0.180.0 Codex answers approval prompts with its own reviewer when none is named.
const APPROVALS_REVIEWER: &str = "user";

pub fn codex_approval_policy(approval: ApprovalMode) -> &'static str {
    match approval {
        ApprovalMode::Allow => "never",
        ApprovalMode::Ask | ApprovalMode::Deny => "on-request",
    }
}

pub fn codex_sandbox_mode(approval: ApprovalMode) -> &'static str {
    match approval {
        ApprovalMode::Ask | ApprovalMode::Deny => "workspace-write",
        ApprovalMode::Allow => "danger-full-access",
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "distinct primitive Codex thread knobs; a params struct would add indirection without clarity"
)]
pub fn build_thread_start_params(
    cwd: &str,
    approval_policy: &str,
    sandbox_mode: &str,
    model: Option<&str>,
    reasoning_effort: Option<&str>,
    service_tier: Option<&str>,
    base_instructions: &str,
    developer_instructions: Option<&str>,
    tool_free: bool,
    process_mcp_servers: &[String],
    native_tools: CodexNativeTools,
) -> Value {
    let mut params = serde_json::json!({
        "model": model.unwrap_or(Model::GPT_5_6_LUNA),
        "cwd": cwd,
        "approvalPolicy": approval_policy,
        "approvalsReviewer": APPROVALS_REVIEWER,
        "sandbox": sandbox_mode,
        "serviceName": "cairn",
        "baseInstructions": base_instructions,
    });
    let mut config = super::home::project_config_overrides(cwd);
    if tool_free {
        params["ephemeral"] = serde_json::json!(true);
        params["environments"] = serde_json::json!([]);
        params["sandbox"] = serde_json::json!("read-only");
        for server in process_mcp_servers {
            config.insert(
                crate::session::mcp::codex_thread_disable_key(server),
                serde_json::json!(false),
            );
        }
        config.insert("web_search".to_string(), serde_json::json!("disabled"));
        config.insert(
            "tools.update_plan.enabled".to_string(),
            serde_json::json!(false),
        );
        config.insert(
            "tools.experimental_request_user_input.enabled".to_string(),
            serde_json::json!(false),
        );
        if native_tools == CodexNativeTools::ImageGeneration {
            config.insert(
                "features.image_generation".to_string(),
                serde_json::json!(true),
            );
        }
    } else {
        params["historyMode"] = serde_json::json!(CodexHistoryMode::PAGINATED);
    }
    insert_effort_override(&mut config, reasoning_effort);
    if !config.is_empty() {
        params["config"] = Value::Object(config);
    }
    if let Some(model) = model {
        params["model"] = serde_json::json!(model);
    }
    if let Some(tier) = service_tier {
        params["serviceTier"] = serde_json::json!(tier);
    }
    if let Some(instructions) = developer_instructions {
        params["developerInstructions"] = serde_json::json!(instructions);
    }
    params
}

pub fn build_thread_revert_params(thread_id: &str, before_turn_id: &str) -> Value {
    serde_json::json!({
        "threadId": thread_id,
        "beforeTurnId": before_turn_id,
    })
}

fn insert_effort_override(
    config: &mut serde_json::Map<String, Value>,
    reasoning_effort: Option<&str>,
) {
    if let Some(effort) = reasoning_effort {
        config.insert(
            "model_reasoning_effort".to_string(),
            serde_json::json!(effort),
        );
    }
}

pub fn cairn_only_thread_config() -> serde_json::Map<String, Value> {
    serde_json::Map::from_iter([
        ("features.shell_tool".to_string(), serde_json::json!(false)),
        (
            "features.unified_exec".to_string(),
            serde_json::json!(false),
        ),
        ("features.view_image".to_string(), serde_json::json!(false)),
        ("web_search".to_string(), serde_json::json!("disabled")),
    ])
}

pub fn scoped_thread_params(mut params: Value, scope: CodexToolScope) -> Value {
    if scope == CodexToolScope::CairnOnly {
        let config = params
            .as_object_mut()
            .expect("thread params are an object")
            .entry("config")
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
        if let Value::Object(config) = config {
            config.extend(cairn_only_thread_config());
        }
    }
    params
}

#[allow(
    clippy::too_many_arguments,
    reason = "distinct primitive Codex thread knobs; a params struct would add indirection without clarity"
)]
pub fn build_thread_resume_params(
    thread_id: &str,
    cwd: &str,
    approval_policy: &str,
    sandbox_mode: &str,
    model: Option<&str>,
    reasoning_effort: Option<&str>,
    service_tier: Option<&str>,
    base_instructions: &str,
    developer_instructions: Option<&str>,
) -> Value {
    let mut params = serde_json::json!({
        "threadId": thread_id,
        "cwd": cwd,
        "approvalPolicy": approval_policy,
        "approvalsReviewer": APPROVALS_REVIEWER,
        "sandbox": sandbox_mode,
        "baseInstructions": base_instructions,
    });
    let mut config = super::home::project_config_overrides(cwd);
    insert_effort_override(&mut config, reasoning_effort);
    if !config.is_empty() {
        params["config"] = Value::Object(config);
    }
    if let Some(model) = model {
        params["model"] = serde_json::json!(model);
    }
    if let Some(tier) = service_tier {
        params["serviceTier"] = serde_json::json!(tier);
    }
    if let Some(instructions) = developer_instructions {
        params["developerInstructions"] = serde_json::json!(instructions);
    }
    params
}

#[allow(
    clippy::too_many_arguments,
    reason = "distinct primitive Codex thread knobs; a params struct would add indirection without clarity"
)]
pub fn build_thread_fork_params(
    thread_id: &str,
    cwd: &str,
    approval_policy: &str,
    sandbox_mode: &str,
    model: Option<&str>,
    reasoning_effort: Option<&str>,
    service_tier: Option<&str>,
    base_instructions: &str,
    developer_instructions: Option<&str>,
) -> Value {
    let mut params = build_thread_resume_params(
        thread_id,
        cwd,
        approval_policy,
        sandbox_mode,
        model,
        reasoning_effort,
        service_tier,
        base_instructions,
        developer_instructions,
    );
    params["deferGoalContinuation"] = serde_json::json!(true);
    params
}

// WHY: Codex refuses deferGoalContinuation on an ephemeral fork, and refuses an ephemeral
// fork of a paginated thread unless its turns are excluded from the response.
pub fn into_thread_snapshot_params(mut fork_params: Value, through: Option<&str>) -> Value {
    if let Some(params) = fork_params.as_object_mut() {
        params.remove("deferGoalContinuation");
    }
    fork_params["ephemeral"] = serde_json::json!(true);
    fork_params["excludeTurns"] = serde_json::json!(true);
    if let Some(turn) = through {
        fork_params["lastTurnId"] = serde_json::json!(turn);
    }
    fork_params
}

pub fn codex_strict_output_schema(schema: &serde_json::Value) -> serde_json::Value {
    let mut schema = schema.clone();
    normalize_codex_strict_schema_node(&mut schema);
    schema
}

fn normalize_codex_strict_schema_node(schema: &mut serde_json::Value) {
    match schema {
        serde_json::Value::Object(map) => {
            for key in [
                "$defs",
                "definitions",
                "properties",
                "patternProperties",
                "dependentSchemas",
            ] {
                if let Some(serde_json::Value::Object(children)) = map.get_mut(key) {
                    for child in children.values_mut() {
                        normalize_codex_strict_schema_node(child);
                    }
                }
            }

            for key in [
                "items",
                "additionalItems",
                "contains",
                "propertyNames",
                "not",
                "if",
                "then",
                "else",
            ] {
                if let Some(child) = map.get_mut(key) {
                    normalize_codex_strict_schema_node(child);
                }
            }

            for key in ["anyOf", "oneOf", "allOf", "prefixItems"] {
                if let Some(serde_json::Value::Array(children)) = map.get_mut(key) {
                    for child in children {
                        normalize_codex_strict_schema_node(child);
                    }
                }
            }

            if is_json_object_schema(map) {
                let property_names = map
                    .get("properties")
                    .and_then(|value| value.as_object())
                    .map(|properties| properties.keys().cloned().collect::<Vec<_>>())
                    .unwrap_or_default();

                let mut required = map
                    .get("required")
                    .and_then(|value| value.as_array())
                    .map(|values| {
                        values
                            .iter()
                            .filter_map(|value| value.as_str().map(str::to_owned))
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();

                let originally_required = required
                    .iter()
                    .cloned()
                    .collect::<std::collections::HashSet<_>>();

                if let Some(serde_json::Value::Object(properties)) = map.get_mut("properties") {
                    for property_name in &property_names {
                        if !originally_required.contains(property_name) {
                            if let Some(property_schema) = properties.get_mut(property_name) {
                                make_schema_nullable(property_schema);
                            }
                        }
                    }
                }

                for property_name in property_names {
                    if !required
                        .iter()
                        .any(|required_name| required_name == &property_name)
                    {
                        required.push(property_name);
                    }
                }

                map.insert(
                    "required".to_string(),
                    serde_json::Value::Array(
                        required
                            .into_iter()
                            .map(serde_json::Value::String)
                            .collect(),
                    ),
                );
                map.insert(
                    "additionalProperties".to_string(),
                    serde_json::Value::Bool(false),
                );
            }
        }
        serde_json::Value::Array(values) => {
            for value in values {
                normalize_codex_strict_schema_node(value);
            }
        }
        _ => {}
    }
}

fn is_json_object_schema(map: &serde_json::Map<String, serde_json::Value>) -> bool {
    if map.contains_key("properties") {
        return true;
    }

    match map.get("type") {
        Some(serde_json::Value::String(kind)) => kind == "object",
        Some(serde_json::Value::Array(kinds)) => kinds.iter().any(|kind| kind == "object"),
        _ => false,
    }
}

fn make_schema_nullable(schema: &mut serde_json::Value) {
    normalize_codex_strict_schema_node(schema);

    let serde_json::Value::Object(map) = schema else {
        return;
    };

    if let Some(serde_json::Value::Array(any_of)) = map.get_mut("anyOf") {
        if !any_of.iter().any(is_null_schema) {
            any_of.push(serde_json::json!({ "type": "null" }));
        }
        return;
    }

    if let Some(serde_json::Value::Array(one_of)) = map.get_mut("oneOf") {
        if !one_of.iter().any(is_null_schema) {
            one_of.push(serde_json::json!({ "type": "null" }));
        }
        return;
    }

    if let Some(serde_json::Value::Array(enum_values)) = map.get_mut("enum") {
        if !enum_values.iter().any(serde_json::Value::is_null) {
            enum_values.push(serde_json::Value::Null);
        }
        return;
    }

    match map.get_mut("type") {
        Some(serde_json::Value::String(kind)) if kind != "null" => {
            let kind = kind.clone();
            map.insert(
                "type".to_string(),
                serde_json::Value::Array(vec![
                    serde_json::Value::String(kind),
                    serde_json::Value::String("null".to_string()),
                ]),
            );
        }
        Some(serde_json::Value::Array(kinds)) => {
            if !kinds.iter().any(|kind| kind == "null") {
                kinds.push(serde_json::Value::String("null".to_string()));
            }
        }
        Some(_) => {}
        None => {
            let original = serde_json::Value::Object(map.clone());
            map.clear();
            map.insert(
                "anyOf".to_string(),
                serde_json::Value::Array(vec![original, serde_json::json!({ "type": "null" })]),
            );
        }
    }
}

fn is_null_schema(schema: &serde_json::Value) -> bool {
    schema
        .as_object()
        .and_then(|map| map.get("type"))
        .is_some_and(|kind| kind == "null")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tool_free_thread_start_carries_the_tool_free_params() {
        let params = build_thread_start_params(
            "/tmp/scratch",
            "on-request",
            "workspace-write",
            Some("gpt-test"),
            None,
            None,
            "BASE",
            None,
            true,
            &["cairn".to_string()],
            CodexNativeTools::None,
        );
        assert_eq!(
            params["config"],
            serde_json::json!({
                "projects": super::super::home::project_config_overrides("/tmp/scratch")["projects"],
                "mcp_servers.cairn.enabled": false,
                "web_search": "disabled",
                "tools.update_plan.enabled": false,
                "tools.experimental_request_user_input.enabled": false,
            })
        );

        let several = build_thread_start_params(
            "/tmp/scratch",
            "on-request",
            "workspace-write",
            None,
            None,
            None,
            "BASE",
            None,
            true,
            &["tm".to_string(), "deck".to_string()],
            CodexNativeTools::None,
        );
        assert_eq!(several["config"]["mcp_servers.tm.enabled"], false);
        assert_eq!(several["config"]["mcp_servers.deck.enabled"], false);
        assert!(several["config"].get("mcp_servers.cairn.enabled").is_none());
    }

    #[test]
    fn an_image_worker_thread_adds_only_its_image_tool() {
        let plain = build_thread_start_params(
            "/tmp/scratch",
            "on-request",
            "workspace-write",
            None,
            Some("low"),
            None,
            "WORKER",
            None,
            true,
            &[],
            CodexNativeTools::None,
        );
        let worker = build_thread_start_params(
            "/tmp/scratch",
            "on-request",
            "workspace-write",
            None,
            Some("low"),
            None,
            "WORKER",
            None,
            true,
            &[],
            CodexNativeTools::ImageGeneration,
        );
        let mut expected = plain.clone();
        expected["config"]["features.image_generation"] = serde_json::json!(true);
        assert_eq!(worker, expected);
        assert!(plain["config"].get("features.image_generation").is_none());
    }

    #[test]
    fn a_resumed_thread_carries_current_instructions() {
        let resumed = build_thread_resume_params(
            "thread-1",
            "/tmp/worktree",
            "on-request",
            "workspace-write",
            Some("gpt-test"),
            Some("medium"),
            None,
            "EDITED BASE",
            Some("EDITED AGENT PROMPT"),
        );

        assert_eq!(resumed["threadId"], "thread-1");

        let started = build_thread_start_params(
            "/tmp/worktree",
            "on-request",
            "workspace-write",
            Some("gpt-test"),
            Some("medium"),
            None,
            "EDITED BASE",
            Some("EDITED AGENT PROMPT"),
            false,
            &[],
            CodexNativeTools::None,
        );
        assert_eq!(resumed["baseInstructions"], started["baseInstructions"]);
        assert_eq!(
            resumed["developerInstructions"],
            started["developerInstructions"]
        );
    }

    #[test]
    fn thread_resume_params_send_base_and_developer_instructions_separately() {
        let params = build_thread_resume_params(
            "thread-1",
            "/tmp/worktree",
            "on-request",
            "workspace-write",
            Some("gpt-test"),
            Some("medium"),
            None,
            "BASE",
            Some("agent content"),
        );

        assert_eq!(params["baseInstructions"], "BASE");
        assert_eq!(params["developerInstructions"], "agent content");
    }

    #[test]
    fn every_thread_open_names_the_user_as_reviewer_under_every_fence() {
        for approval in [ApprovalMode::Allow, ApprovalMode::Ask, ApprovalMode::Deny] {
            let (policy, sandbox) = (
                codex_approval_policy(approval),
                codex_sandbox_mode(approval),
            );
            let start = |tool_free| {
                build_thread_start_params(
                    "/tmp/worktree",
                    policy,
                    sandbox,
                    None,
                    None,
                    None,
                    "BASE",
                    None,
                    tool_free,
                    &[],
                    CodexNativeTools::None,
                )
            };
            let resume = build_thread_resume_params(
                "thread-1",
                "/tmp/worktree",
                policy,
                sandbox,
                None,
                None,
                None,
                "BASE",
                None,
            );
            let fork = build_thread_fork_params(
                "thread-1",
                "/tmp/worktree",
                policy,
                sandbox,
                None,
                None,
                None,
                "BASE",
                None,
            );
            for params in [start(false), start(true), resume, fork] {
                assert_eq!(params["approvalsReviewer"], "user", "{params}");
            }
        }
    }

    #[test]
    fn empty_developer_instructions_are_omitted() {
        let developer: Option<&str> = None;
        let params = build_thread_start_params(
            "/tmp/worktree",
            "on-request",
            "workspace-write",
            Some("gpt-test"),
            Some("medium"),
            None,
            "BASE",
            developer,
            false,
            &[],
            CodexNativeTools::None,
        );

        assert_eq!(params["baseInstructions"], "BASE");
        assert!(params.get("developerInstructions").is_none());
    }

    #[test]
    fn a_cairn_only_thread_carries_the_disabling_keys_on_every_open() {
        let start = build_thread_start_params(
            "/tmp/worktree",
            "on-request",
            "workspace-write",
            Some("gpt-test"),
            Some("high"),
            None,
            "BASE",
            None,
            false,
            &["cairn".to_string()],
            CodexNativeTools::None,
        );
        let resume = build_thread_resume_params(
            "thread-1",
            "/tmp/worktree",
            "on-request",
            "workspace-write",
            Some("gpt-test"),
            Some("high"),
            None,
            "BASE",
            None,
        );
        let fork = build_thread_fork_params(
            "thread-1",
            "/tmp/worktree",
            "on-request",
            "workspace-write",
            Some("gpt-test"),
            Some("high"),
            None,
            "BASE",
            None,
        );
        for ordinary in [start, resume, fork] {
            let scoped = scoped_thread_params(ordinary.clone(), CodexToolScope::CairnOnly);
            assert_eq!(scoped["config"]["features.shell_tool"], false);
            assert_eq!(scoped["config"]["features.unified_exec"], false);
            assert_eq!(scoped["config"]["features.view_image"], false);
            assert_eq!(scoped["config"]["web_search"], "disabled");
            for (key, value) in ordinary["config"].as_object().unwrap() {
                assert_eq!(&scoped["config"][key], value, "{key}");
            }
            assert_eq!(
                scoped_thread_params(ordinary.clone(), CodexToolScope::Ordinary),
                ordinary
            );
            for key in cairn_only_thread_config().keys() {
                assert!(ordinary["config"].get(key).is_none(), "{key}");
            }
        }
        let bare = scoped_thread_params(serde_json::json!({}), CodexToolScope::CairnOnly);
        assert_eq!(bare["config"], Value::Object(cairn_only_thread_config()));
    }

    fn key_names(params: &Value) -> Vec<&str> {
        let mut keys: Vec<&str> = params
            .as_object()
            .expect("params are an object")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        keys
    }

    #[test]
    fn thread_resume_sends_only_protocol_keys_with_effort_in_config() {
        let params = build_thread_resume_params(
            "thread-1",
            "/tmp/worktree",
            "on-request",
            "workspace-write",
            Some("gpt-test"),
            Some("high"),
            Some("priority"),
            "BASE",
            Some("AGENT"),
        );
        assert_eq!(
            key_names(&params),
            [
                "approvalPolicy",
                "approvalsReviewer",
                "baseInstructions",
                "config",
                "cwd",
                "developerInstructions",
                "model",
                "sandbox",
                "serviceTier",
                "threadId",
            ]
        );
        assert_eq!(params["config"], {
            let mut expected = super::super::home::project_config_overrides("/tmp/worktree");
            expected.insert("model_reasoning_effort".into(), serde_json::json!("high"));
            Value::Object(expected)
        });
    }

    #[test]
    fn thread_fork_sends_only_protocol_keys_with_effort_in_config() {
        let params = build_thread_fork_params(
            "thread-1",
            "/tmp/worktree",
            "on-request",
            "workspace-write",
            Some("gpt-test"),
            Some("high"),
            Some("priority"),
            "BASE",
            Some("AGENT"),
        );
        assert_eq!(
            key_names(&params),
            [
                "approvalPolicy",
                "approvalsReviewer",
                "baseInstructions",
                "config",
                "cwd",
                "deferGoalContinuation",
                "developerInstructions",
                "model",
                "sandbox",
                "serviceTier",
                "threadId",
            ]
        );
        assert_eq!(params["config"], {
            let mut expected = super::super::home::project_config_overrides("/tmp/worktree");
            expected.insert("model_reasoning_effort".into(), serde_json::json!("high"));
            Value::Object(expected)
        });
    }

    #[test]
    fn no_configured_effort_sends_no_effort_override() {
        let resumed = build_thread_resume_params(
            "thread-1",
            "/tmp/worktree",
            "on-request",
            "workspace-write",
            None,
            None,
            None,
            "BASE",
            None,
        );
        assert_eq!(
            resumed["config"],
            Value::Object(super::super::home::project_config_overrides(
                "/tmp/worktree"
            ))
        );
        let started = build_thread_start_params(
            "/tmp/worktree",
            "on-request",
            "workspace-write",
            None,
            None,
            None,
            "BASE",
            None,
            false,
            &[],
            CodexNativeTools::None,
        );
        assert_eq!(started["config"], resumed["config"]);
    }

    #[test]
    fn codex_strict_output_schema_normalizes_deep_research_scope_schema() {
        let schema = serde_json::json!({
            "type": "object",
            "required": ["question", "summary", "angles"],
            "properties": {
                "question": { "type": "string" },
                "summary": { "type": "string" },
                "angles": {
                    "type": "array",
                    "minItems": 3,
                    "maxItems": 6,
                    "items": {
                        "type": "object",
                        "required": ["label", "query"],
                        "properties": {
                            "label": { "type": "string" },
                            "query": { "type": "string" },
                            "rationale": { "type": "string" }
                        }
                    }
                }
            }
        });

        let normalized = codex_strict_output_schema(&schema);

        assert_eq!(
            normalized["additionalProperties"],
            serde_json::Value::Bool(false)
        );
        assert_required_keys(&normalized, &["question", "summary", "angles"]);

        let angle_schema = &normalized["properties"]["angles"]["items"];
        assert_eq!(
            angle_schema["additionalProperties"],
            serde_json::Value::Bool(false)
        );
        assert_required_keys(angle_schema, &["label", "query", "rationale"]);
        assert_eq!(
            angle_schema["properties"]["rationale"]["type"],
            serde_json::json!(["string", "null"])
        );
        assert_eq!(
            angle_schema["properties"]["label"],
            serde_json::json!({ "type": "string" })
        );
    }

    fn assert_required_keys(schema: &serde_json::Value, expected: &[&str]) {
        let mut actual = schema["required"]
            .as_array()
            .expect("schema required must be an array")
            .iter()
            .map(|value| value.as_str().expect("required item must be a string"))
            .collect::<Vec<_>>();
        actual.sort_unstable();

        let mut expected = expected.to_vec();
        expected.sort_unstable();

        assert_eq!(actual, expected);
    }
}
