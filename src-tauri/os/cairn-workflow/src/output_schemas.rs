use std::path::Path;

pub const REVIEW_VERDICT_PRESET: &str = "review-verdict";

fn embedded_preset_schema(schema_name: &str) -> Option<&'static str> {
    match schema_name {
        "document" => Some(include_str!("../../../resources/schemas/document.json")),
        "plan" => Some(include_str!("../../../resources/schemas/plan.json")),
        "tasklist" => Some(include_str!("../../../resources/schemas/tasklist.json")),
        "review" => Some(include_str!("../../../resources/schemas/review.json")),
        REVIEW_VERDICT_PRESET => Some(include_str!(
            "../../../resources/schemas/review-verdict.json"
        )),
        "checklist" => Some(include_str!("../../../resources/schemas/checklist.json")),
        "implementation" => Some(include_str!(
            "../../../resources/schemas/implementation.json"
        )),
        "return" => Some(include_str!("../../../resources/schemas/return.json")),
        "page" => Some(include_str!("../../../resources/schemas/page.json")),
        _ => None,
    }
}

// WHY: the frontend imports `preset-schema-names.json` (`schemaTree.ts`), and
// the test below holds that file equal to this list.
pub const PRESET_SCHEMAS: &[&str] = &[
    "document",
    "plan",
    "tasklist",
    "review",
    "checklist",
    "implementation",
    "return",
];

pub fn is_preset_schema(name: &str) -> bool {
    PRESET_SCHEMAS.contains(&name)
}

fn load_preset_schema(schema_dir: &Path, schema_name: &str) -> Result<serde_json::Value, String> {
    let schema_path = schema_dir.join(format!("{}.json", schema_name));

    if !schema_path.exists() {
        return Err(format!(
            "Preset schema '{}' not found at {:?}",
            schema_name, schema_path
        ));
    }

    let content = std::fs::read_to_string(&schema_path)
        .map_err(|e| format!("Failed to read schema file {:?}: {}", schema_path, e))?;

    serde_json::from_str(&content)
        .map_err(|e| format!("Failed to parse schema JSON from {:?}: {}", schema_path, e))
}

pub fn load_embedded_preset_schema(schema_name: &str) -> Result<serde_json::Value, String> {
    let content = embedded_preset_schema(schema_name)
        .ok_or_else(|| format!("Embedded preset schema '{}' is not available", schema_name))?;
    serde_json::from_str(content)
        .map_err(|e| format!("Failed to parse embedded schema '{}': {}", schema_name, e))
}

pub fn resolve_output_schema(
    schema_dir: Option<&Path>,
    output_schema: &crate::models::OutputSchema,
) -> Result<serde_json::Value, String> {
    match output_schema {
        crate::models::OutputSchema::Preset(name) if name == REVIEW_VERDICT_PRESET => {
            load_embedded_preset_schema(name)
        }
        crate::models::OutputSchema::Preset(name) => {
            if !is_preset_schema(name) {
                return Err(format!(
                    "Unknown preset schema '{}'. Valid presets: {:?}",
                    name, PRESET_SCHEMAS
                ));
            }
            match schema_dir {
                Some(dir) => {
                    load_preset_schema(dir, name).or_else(|_| load_embedded_preset_schema(name))
                }
                None => load_embedded_preset_schema(name),
            }
        }
        crate::models::OutputSchema::Custom(schema) => Ok(schema.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_is_a_shape_not_an_output_contract() {
        load_embedded_preset_schema("page").expect("the page shape is embedded");
        assert!(resolve_output_schema(
            None,
            &crate::models::OutputSchema::Preset("page".to_string())
        )
        .is_err());
    }

    #[test]
    fn every_listed_preset_resolves_from_the_embedded_registry() {
        for name in PRESET_SCHEMAS {
            let schema = resolve_output_schema(
                None,
                &crate::models::OutputSchema::Preset((*name).to_string()),
            )
            .unwrap_or_else(|error| panic!("preset `{name}` does not resolve: {error}"));
            let fields = schema
                .get("properties")
                .and_then(|value| value.as_object())
                .unwrap_or_else(|| panic!("preset `{name}` declares no properties"));
            assert!(!fields.is_empty(), "preset `{name}` declares no fields");
        }
    }

    #[test]
    fn the_published_preset_names_are_exactly_the_list() {
        let published: Vec<String> =
            serde_json::from_str(include_str!("../preset-schema-names.json"))
                .expect("preset-schema-names.json is a JSON array of strings");
        let expected = serde_json::to_string_pretty(PRESET_SCHEMAS).unwrap();
        assert_eq!(
            published, PRESET_SCHEMAS,
            "src-tauri/os/cairn-workflow/preset-schema-names.json must list PRESET_SCHEMAS \
             in order; write it as:\n{expected}"
        );
    }
}
