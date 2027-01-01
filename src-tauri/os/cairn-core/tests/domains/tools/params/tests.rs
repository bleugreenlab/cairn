use cairn_core::tools::params::*;
use serde_json::{json, Map, Value};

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
