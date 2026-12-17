use evalexpr::ContextWithMutableVariables;
use serde_json::Value;
use std::collections::HashMap;

pub fn evaluate_programmatic_condition(
    expression: &str,
    artifact_data: &Value,
    ports: &[String],
) -> Result<String, String> {
    let context = build_evalexpr_context(artifact_data)?;

    let result = evalexpr::eval_with_context(expression, &context)
        .map_err(|e| format!("Expression evaluation error: {}", e))?;

    match result {
        evalexpr::Value::Boolean(true) => ports
            .first()
            .cloned()
            .ok_or_else(|| "No ports defined".to_string()),
        evalexpr::Value::Boolean(false) => ports
            .get(1)
            .cloned()
            .ok_or_else(|| "Need at least 2 ports for boolean conditions".to_string()),
        evalexpr::Value::String(s) => {
            let s_lower = s.to_lowercase();
            ports
                .iter()
                .find(|p| p.to_lowercase() == s_lower)
                .cloned()
                .ok_or_else(|| format!("Result '{}' doesn't match any port: {:?}", s, ports))
        }
        evalexpr::Value::Int(i) => {
            let idx = i as usize;
            ports
                .get(idx)
                .cloned()
                .ok_or_else(|| format!("Index {} out of range for ports: {:?}", idx, ports))
        }
        evalexpr::Value::Float(f) => {
            let idx = f.floor() as usize;
            ports
                .get(idx)
                .cloned()
                .ok_or_else(|| format!("Index {} out of range for ports: {:?}", idx, ports))
        }
        _ => Err(format!("Unsupported expression result type: {:?}", result)),
    }
}

fn build_evalexpr_context(data: &Value) -> Result<evalexpr::HashMapContext, String> {
    let mut context = evalexpr::HashMapContext::new();
    let flat = flatten_json(data, "");

    for (key, value) in flat {
        let eval_value = json_to_evalexpr_value(&value);
        context
            .set_value(key, eval_value)
            .map_err(|e| format!("Failed to set context value: {}", e))?;
    }

    Ok(context)
}

fn flatten_json(value: &Value, prefix: &str) -> HashMap<String, Value> {
    let mut result = HashMap::new();

    match value {
        Value::Object(map) => {
            for (k, v) in map {
                let new_prefix = if prefix.is_empty() {
                    k.clone()
                } else {
                    format!("{}.{}", prefix, k)
                };
                result.extend(flatten_json(v, &new_prefix));
            }
        }
        Value::Array(arr) => {
            for (i, v) in arr.iter().enumerate() {
                let new_prefix = format!("{}[{}]", prefix, i);
                result.extend(flatten_json(v, &new_prefix));
            }
            if !prefix.is_empty() {
                result.insert(
                    format!("{}.length", prefix),
                    Value::Number(arr.len().into()),
                );
            }
        }
        _ => {
            if !prefix.is_empty() {
                result.insert(prefix.to_string(), value.clone());
            }
        }
    }

    result
}

fn json_to_evalexpr_value(value: &Value) -> evalexpr::Value {
    match value {
        Value::Null => evalexpr::Value::Empty,
        Value::Bool(b) => evalexpr::Value::Boolean(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                evalexpr::Value::Int(i)
            } else if let Some(f) = n.as_f64() {
                evalexpr::Value::Float(f)
            } else {
                evalexpr::Value::Empty
            }
        }
        Value::String(s) => evalexpr::Value::String(s.clone()),
        Value::Array(_) | Value::Object(_) => evalexpr::Value::String(value.to_string()),
    }
}

pub fn serialize_context_for_ai(artifact_data: &Value) -> String {
    serde_json::to_string_pretty(artifact_data).unwrap_or_else(|_| "{}".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_flatten_json() {
        let data = json!({
            "plan": {
                "risk_score": 7,
                "has_breaking_changes": true
            },
            "files": ["a.rs", "b.rs"]
        });

        let flat = flatten_json(&data, "");

        assert_eq!(flat.get("files[0]"), Some(&json!("a.rs")));
        assert_eq!(flat.get("files.length"), Some(&json!(2)));
    }

    #[test]
    fn test_evaluate_boolean_condition() {
        let data = json!({
            "plan": {
                "risk_score": 8
            }
        });
        let ports = vec!["high_risk".to_string(), "low_risk".to_string()];

        let result = evaluate_programmatic_condition("plan.risk_score > 7", &data, &ports);
        assert_eq!(result, Ok("high_risk".to_string()));

        let result = evaluate_programmatic_condition("plan.risk_score > 10", &data, &ports);
        assert_eq!(result, Ok("low_risk".to_string()));
    }

    #[test]
    fn test_evaluate_string_condition() {
        let data = json!({
            "analysis": {
                "severity": "high"
            }
        });
        let ports = vec!["low".to_string(), "medium".to_string(), "high".to_string()];

        let result = evaluate_programmatic_condition("analysis.severity", &data, &ports);
        assert_eq!(result, Ok("high".to_string()));
    }
}
