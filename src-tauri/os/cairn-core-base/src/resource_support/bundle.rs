use serde_json::{json, Map, Value};

pub fn compose(
    base: Option<&Value>,
    payload: &Value,
    is_patch: bool,
    default_entry: &str,
) -> Result<Value, String> {
    let changes = payload
        .as_object()
        .ok_or_else(|| "the payload is an object".to_string())?;
    let mut page: Map<String, Value> = if is_patch {
        base.and_then(Value::as_object).cloned().ok_or_else(|| {
            "there is nothing here to patch yet: write it first with mode `create`".to_string()
        })?
    } else {
        Map::new()
    };
    for (key, value) in changes {
        if is_patch && key == "files" {
            let edits = value.as_object().ok_or_else(|| {
                "payload.files must be an object of path -> text, with null deleting a file"
                    .to_string()
            })?;
            let files = page
                .entry("files")
                .or_insert_with(|| json!({}))
                .as_object_mut()
                .ok_or_else(|| "the stored page's files are not an object".to_string())?;
            for (path, content) in edits {
                if content.is_null() {
                    files.remove(path);
                } else {
                    files.insert(path.clone(), content.clone());
                }
            }
        } else if value.is_null() {
            page.remove(key);
        } else {
            page.insert(key.clone(), value.clone());
        }
    }
    page.entry("entry")
        .or_insert_with(|| Value::String(default_entry.to_string()));
    Ok(Value::Object(page))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn patch_merges_files_per_path_null_deletes_and_other_keys_replace() {
        let base = json!({"title": "Old", "description": "d", "entry": "index.js",
                          "files": {"index.js": "a", "chart.js": "b", "old.js": "c"}});
        let patched = compose(
            Some(&base),
            &json!({"title": "New", "description": null,
                    "files": {"chart.js": "b2", "old.js": null, "new.js": "d"}}),
            true,
            "index.js",
        )
        .unwrap();
        assert_eq!(patched["title"], "New");
        assert!(patched.get("description").is_none());
        assert_eq!(
            patched["files"],
            json!({"index.js": "a", "chart.js": "b2", "new.js": "d"})
        );
        assert_eq!(patched["entry"], "index.js");

        compose(None, &json!({"files": {}}), true, "index.js").unwrap_err();
    }
}
