//! Output schema resolution and management.
//!
//! Preset schemas are loaded from a configurable directory.
//! Custom schemas are passed directly as JSON.

use std::path::Path;

/// Branch-bound verdict contract for a recipe's terminal artifact.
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
        // Embedded but deliberately NOT a preset: see `page_is_a_shape_not_an_output_contract`.
        "page" => Some(include_str!("../../../resources/schemas/page.json")),
        _ => None,
    }
}

/// Preset schema names offered for standalone output contracts.
///
/// `preset-schema-names.json` at the crate root publishes this list to the
/// frontend, which offers it as the run dialog's preset choices; a test below
/// holds the two equal.
pub const PRESET_SCHEMAS: &[&str] = &[
    "document",
    "plan",
    "tasklist",
    "review",
    "checklist",
    "implementation",
    "return",
];

/// Check if a schema name is a preset
pub fn is_preset_schema(name: &str) -> bool {
    PRESET_SCHEMAS.contains(&name)
}

/// Load a preset schema from a schema directory.
///
/// `schema_dir` is host-specific:
/// - Tauri: `resource_dir/resources/schemas`
/// - cairn-server: a configured path or embedded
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

/// Parse a preset straight from the embedded registry, bypassing the host's
/// schema directory. Callers that need a preset's shape as a value (rather than
/// to validate against it) read it here so there is one definition of each
/// preset's fields in the codebase.
pub fn load_embedded_preset_schema(schema_name: &str) -> Result<serde_json::Value, String> {
    let content = embedded_preset_schema(schema_name)
        .ok_or_else(|| format!("Embedded preset schema '{}' is not available", schema_name))?;
    serde_json::from_str(content)
        .map_err(|e| format!("Failed to parse embedded schema '{}': {}", schema_name, e))
}

/// Resolve an output schema to its JSON Schema value.
/// - For preset names (e.g., "plan"), loads from the schema directory
/// - For custom schemas (already a JSON object), returns as-is
pub fn resolve_output_schema(
    schema_dir: Option<&Path>,
    output_schema: &crate::models::OutputSchema,
) -> Result<serde_json::Value, String> {
    match output_schema {
        // A verdict is meaningful only as a recipe's terminal output. It is not
        // a standalone run or delegation choice, and its schema cannot be
        // replaced by a host's schema-directory override.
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

    /// A page is written only through the page store (`cairn-core` `pages`),
    /// which layers the rules a JSON Schema cannot state on top of this shape,
    /// and the generic artifact path refuses the `page` type. Offered as an
    /// output contract, it would be one no node could ever satisfy, so it is
    /// embedded for the store's validation and kept off the preset list the run
    /// dialog offers.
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
        // A standalone choice with no embedded schema could resolve on one
        // host but fail on another at write time.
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
        // The frontend imports this file rather than reading Rust source, so a
        // crate move, a visibility change, or a reformat cannot desynchronise the
        // two sides; only the list itself can, and this is where that is caught.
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
