use serde::{Deserialize, Serialize};

use super::repo_paths::validate_repo_glob;

pub const PREVIEW_UI_TREE: &[&str] = &["src", "packages/ui"];

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PreviewSettings {
    #[serde(default)]
    pub required: PreviewRequiredSettings,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PreviewRequiredSettings {
    #[serde(default = "default_preview_impact")]
    pub impact: Vec<String>,
    #[serde(default = "default_preview_exclude")]
    pub exclude: Vec<String>,
}

fn default_preview_impact() -> Vec<String> {
    PREVIEW_UI_TREE
        .iter()
        .map(|root| format!("{root}/**"))
        .collect()
}

fn default_preview_exclude() -> Vec<String> {
    vec!["**/*.test.*".into(), "**/__tests__/**".into()]
}

impl PreviewRequiredSettings {
    pub fn validate(&self) -> Result<(), String> {
        for pattern in &self.impact {
            let prefix = pattern.split(['*', '?', '[', '{']).next().unwrap_or("");
            if !PREVIEW_UI_TREE
                .iter()
                .any(|root| pattern.as_str() == *root || prefix.starts_with(&format!("{root}/")))
            {
                return Err(format!(
                    "previews.required.impact: glob `{pattern}` is outside the served UI roots: {}; impact may only narrow these trees",
                    PREVIEW_UI_TREE.join(", ")
                ));
            }
            validate_repo_glob(pattern)
                .map_err(|error| format!("previews.required.impact: {error}"))?;
        }
        for pattern in &self.exclude {
            validate_repo_glob(pattern)
                .map_err(|error| format!("previews.required.exclude: {error}"))?;
        }
        Ok(())
    }
}

impl Default for PreviewRequiredSettings {
    fn default() -> Self {
        Self {
            impact: default_preview_impact(),
            exclude: default_preview_exclude(),
        }
    }
}
