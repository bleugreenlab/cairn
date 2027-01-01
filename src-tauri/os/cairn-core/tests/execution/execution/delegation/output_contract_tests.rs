use cairn_core::execution::delegation::resolve_delegated_output_contract;
use cairn_core::models::OutputSchema;
use serde_json::json;

#[test]
fn unknown_preset_is_rejected() {
    let schema = OutputSchema::Preset("nonexistent".to_string());
    resolve_delegated_output_contract(Some(&schema)).unwrap_err();
}

#[test]
fn malformed_inline_schema_is_rejected() {
    let schema = OutputSchema::Custom(json!({"type": "string", "pattern": "("}));
    resolve_delegated_output_contract(Some(&schema)).unwrap_err();
}
