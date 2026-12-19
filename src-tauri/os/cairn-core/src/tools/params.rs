use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

pub const TOOL_ITEM_JSON_LIMIT: usize = 256 * 1024;
pub const TOOL_BATCH_JSON_LIMIT: usize = 1024 * 1024;
const ENV_VALUE_LIMIT: usize = 4096;
const ENV_TOTAL_LIMIT: usize = 16 * 1024;

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ParamType {
    String,
    Number,
    Boolean,
    Json,
}

impl ParamType {
    fn name(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Number => "number",
            Self::Boolean => "boolean",
            Self::Json => "json",
        }
    }

    fn accepts(self, value: &Value) -> bool {
        match self {
            Self::String => value.is_string(),
            Self::Number => value.is_number(),
            Self::Boolean => value.is_boolean(),
            Self::Json => true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParamSpec {
    #[serde(rename = "type")]
    pub kind: ParamType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default)]
    pub required: bool,
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    pub default: Option<Value>,
}

fn present_value<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(d).map(Some)
}

pub type Params = BTreeMap<String, ParamSpec>;

fn env_key(name: &str) -> String {
    let prefix = cairn_common::run_contract::TOOL_PARAM_ENV_PREFIX;
    format!("{prefix}{}", name.to_ascii_uppercase().replace('-', "_"))
}

pub fn validate_params(params: &Params) -> Result<(), String> {
    let mut projected = BTreeSet::new();
    for (name, spec) in params {
        if !name
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        {
            return Err("parameter names must be ASCII identifiers with optional hyphens after the first character".into());
        }
        if !projected.insert(env_key(name)) {
            return Err(format!(
                "parameter `{name}` has a colliding environment name"
            ));
        }
        if spec
            .default
            .as_ref()
            .is_some_and(|value| !spec.kind.accepts(value))
        {
            return Err(format!("default for `{name}` must be {}", spec.kind.name()));
        }
    }
    Ok(())
}

pub fn resolve_params(
    uri: &str,
    params: &Params,
    args: Option<&Value>,
) -> Result<Map<String, Value>, String> {
    let refusal = |reason: &str| {
        let declared = params
            .iter()
            .map(|(name, spec)| format!("{name}: {}", spec.kind.name()))
            .collect::<Vec<_>>()
            .join(", ");
        format!("{uri}: {reason}; declared parameters: [{}]", declared)
    };
    let empty = Map::new();
    let args = match args {
        None => &empty,
        Some(Value::Object(args)) => args,
        Some(_) => return Err(refusal("args_json must be an object")),
    };
    if args.keys().any(|key| !params.contains_key(key)) {
        return Err(refusal("args_json contains an undeclared parameter"));
    }
    let mut resolved = Map::new();
    for (name, spec) in params {
        match args.get(name).or(spec.default.as_ref()) {
            Some(value) if spec.kind.accepts(value) => {
                resolved.insert(name.clone(), value.clone());
            }
            Some(_) => return Err(refusal(&format!("wrong type for `{name}`"))),
            None if spec.required => return Err(refusal(&format!("missing `{name}`"))),
            None => {}
        }
    }
    let bytes = serde_json::to_vec(&resolved).map_err(|_| refusal("cannot encode arguments"))?;
    if bytes.len() > TOOL_ITEM_JSON_LIMIT {
        return Err(refusal("resolved arguments exceed 256 KiB"));
    }
    Ok(resolved)
}

pub fn scalar_env(args: &Map<String, Value>) -> Vec<(String, String)> {
    let mut remaining = ENV_TOTAL_LIMIT;
    let mut env = Vec::new();
    for (name, value) in args {
        let value = match value {
            Value::String(s) => s.clone(),
            Value::Number(n) => n.to_string(),
            Value::Bool(b) => b.to_string(),
            _ => continue,
        };
        if value.len() > ENV_VALUE_LIMIT || value.contains('\0') {
            continue;
        }
        let key = env_key(name);
        let bytes = key.len() + value.len() + 2;
        if bytes <= remaining {
            remaining -= bytes;
            env.push((key, value));
        }
    }
    env
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn null_defaults_are_distinct_from_absence() {
        let params = serde_json::from_value(json!({
            "explicit": {"type": "json", "default": null},
            "absent": {"type": "json"}
        }))
        .unwrap();
        validate_params(&params).unwrap();
        assert_eq!(
            Value::Object(resolve_params("tool", &params, None).unwrap()),
            json!({"explicit": null})
        );
    }

    #[test]
    fn argument_errors_do_not_echo_supplied_keys_or_values() {
        let params =
            serde_json::from_value(json!({"count": {"type": "number", "required": true}})).unwrap();
        for args in [
            json!({"sensitive": 1}),
            json!({"count": "sensitive"}),
            json!({"count": null}),
            json!({}),
        ] {
            let error = resolve_params("tool", &params, Some(&args)).unwrap_err();
            assert!(error.contains("count: number"));
            assert!(!error.contains("sensitive"));
        }
    }

    #[test]
    fn colliding_projections_and_invalid_defaults_are_refused() {
        for schema in [
            json!({"test-key": {"type": "string"}, "TEST_KEY": {"type": "number"}}),
            json!({"key": {"type": "number", "default": null}}),
        ] {
            assert!(validate_params(&serde_json::from_value(schema).unwrap()).is_err());
        }
    }

    #[test]
    fn scalar_projection_leaves_special_values_in_json() {
        let mut args = Map::new();
        args.insert("large".into(), json!("x".repeat(ENV_VALUE_LIMIT + 1)));
        args.insert("nul".into(), json!("a\0b"));
        args.insert("script".into(), json!("$(not_a_command)\n'"));
        assert_eq!(
            scalar_env(&args),
            vec![("CAIRN_PARAM_SCRIPT".into(), "$(not_a_command)\n'".into())]
        );
    }
}
