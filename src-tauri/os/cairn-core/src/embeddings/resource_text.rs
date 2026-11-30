//! Prose extraction for corpus resources.
//!
//! Resources are embedded as-is (no fenced-code stripping). For artifacts, the
//! embeddable text is the concatenation of the prose fields that carry meaning
//! for recall, selected per artifact type. Unknown/custom types fall back to
//! joining all top-level string values.

use serde_json::Value;

/// Build the embeddable text for an artifact of `artifact_type` from its `data`
/// JSON. Returns `None` when no prose is present (an empty result should enqueue
/// a delete rather than an upsert).
pub(crate) fn artifact_embed_text(artifact_type: &str, data: &Value) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    match artifact_type {
        "document" | "plan" => {
            push_str(&mut parts, data, "title");
            push_str(&mut parts, data, "summary");
            push_str(&mut parts, data, "content");
        }
        "implementation" => {
            push_str(&mut parts, data, "title");
            push_str(&mut parts, data, "summary");
            push_str(&mut parts, data, "body");
        }
        "review" => {
            push_str(&mut parts, data, "summary");
            if let Some(comments) = data.get("comments").and_then(Value::as_array) {
                for comment in comments {
                    push_str(&mut parts, comment, "message");
                }
            }
        }
        "tasklist" => {
            push_str(&mut parts, data, "objective");
            push_str_array(&mut parts, data, "requirements");
            if let Some(tasks) = data.get("tasks").and_then(Value::as_array) {
                for task in tasks {
                    push_str(&mut parts, task, "title");
                }
            }
        }
        "checklist" => {
            push_str(&mut parts, data, "title");
            if let Some(items) = data.get("items").and_then(Value::as_array) {
                for item in items {
                    push_str(&mut parts, item, "task");
                }
            }
        }
        "return" => {
            push_str(&mut parts, data, "content");
        }
        _ => {
            // Unknown/custom type: join all top-level string values.
            if let Some(obj) = data.as_object() {
                for value in obj.values() {
                    if let Some(text) = non_empty_str(value) {
                        parts.push(text.to_string());
                    }
                }
            }
        }
    }

    let joined = parts.join("\n");
    if joined.trim().is_empty() {
        None
    } else {
        Some(joined)
    }
}

fn non_empty_str(value: &Value) -> Option<&str> {
    value
        .as_str()
        .map(str::trim)
        .filter(|text| !text.is_empty())
}

fn push_str(parts: &mut Vec<String>, obj: &Value, key: &str) {
    if let Some(text) = obj.get(key).and_then(non_empty_str) {
        parts.push(text.to_string());
    }
}

fn push_str_array(parts: &mut Vec<String>, obj: &Value, key: &str) {
    if let Some(items) = obj.get(key).and_then(Value::as_array) {
        for item in items {
            if let Some(text) = non_empty_str(item) {
                parts.push(text.to_string());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn unknown_type_joins_top_level_strings() {
        let data = json!({
            "foo": "alpha",
            "bar": "beta",
            "count": 3,
            "flag": true
        });
        let text = artifact_embed_text("custom", &data).unwrap();
        // Order of object keys is preserved by serde_json; both strings present.
        assert!(text.contains("alpha"));
        assert!(text.contains("beta"));
        assert!(!text.contains('3'));
    }
}
