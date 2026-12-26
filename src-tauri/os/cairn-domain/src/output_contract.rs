use serde_json::Value;

pub fn check_schema(schema: &Value) -> Result<(), String> {
    if !schema.is_object() {
        return Err("`output` must be a JSON Schema object.".to_string());
    }
    jsonschema::validator_for(schema)
        .map(|_| ())
        .map_err(|error| format!("`output` is not a valid JSON Schema: {error}"))
}

pub fn parse_answer(schema: &Value, text: &str) -> Result<Value, String> {
    let value: Value =
        serde_json::from_str(text).map_err(|e| format!("Output is not valid JSON: {e}"))?;
    jsonschema::validator_for(schema)
        .map_err(|e| format!("Invalid output JSON Schema: {e}"))?
        .validate(&value)
        .map_err(|e| format!("Output contract violation: {e}"))?;
    Ok(value)
}

pub fn correction(error: &str) -> String {
    format!("Your previous answer violated the required output contract: {error}. Return a corrected answer only.")
}
