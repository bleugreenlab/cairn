use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectReference {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
}

#[doc(hidden)]
pub fn get_references_dir(config_dir: &Path) -> PathBuf {
    config_dir.join("references")
}

pub fn configured_reference_path(
    config_dir: &Path,
    reference: &ProjectReference,
) -> Option<PathBuf> {
    if reference.git.is_some() {
        Some(get_references_dir(config_dir).join(&reference.name))
    } else {
        reference.path.as_deref().map(expand_tilde)
    }
}

#[doc(hidden)]
pub fn expand_tilde(path: &str) -> PathBuf {
    if let Some(rest) = path.strip_prefix("~/") {
        if let Some(home) = dirs::home_dir() {
            return home.join(rest);
        }
    }
    PathBuf::from(path)
}
