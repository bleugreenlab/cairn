pub use cairn_config::project_reference::ProjectReference;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReferenceStatus {
    pub name: String,
    pub description: String,
    pub reference_type: ReferenceType,
    pub resolved_path: Option<String>,
    pub exists: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GlobalReference {
    #[doc(hidden)]
    pub name: String,
    path: String,
    #[doc(hidden)]
    pub git_url: Option<String>,
    #[doc(hidden)]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[doc(hidden)]
pub struct ContentsFile(pub BTreeMap<String, String>);

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ReferenceType {
    Git,
    Local,
}

#[doc(hidden)]
pub fn get_references_dir(config_dir: &Path) -> PathBuf {
    config_dir.join("references")
}

fn contents_path(config_dir: &Path) -> PathBuf {
    get_references_dir(config_dir).join("contents.yaml")
}

#[doc(hidden)]
pub fn load_contents(config_dir: &Path) -> ContentsFile {
    let path = contents_path(config_dir);
    if !path.exists() {
        return ContentsFile::default();
    }
    std::fs::read_to_string(&path)
        .ok()
        .and_then(|s| serde_yaml::from_str(&s).ok())
        .unwrap_or_default()
}

fn save_contents(config_dir: &Path, contents: &ContentsFile) -> Result<(), String> {
    let dir = get_references_dir(config_dir);
    std::fs::create_dir_all(&dir)
        .map_err(|e| format!("Failed to create references directory: {}", e))?;
    let yaml = serde_yaml::to_string(contents)
        .map_err(|e| format!("Failed to serialize contents: {}", e))?;
    std::fs::write(contents_path(config_dir), yaml)
        .map_err(|e| format!("Failed to write contents.yaml: {}", e))
}

pub fn save_reference_description(
    config_dir: &Path,
    name: &str,
    description: &str,
) -> Result<(), String> {
    let mut contents = load_contents(config_dir);
    if description.is_empty() {
        contents.0.remove(name);
    } else {
        contents.0.insert(name.to_string(), description.to_string());
    }
    save_contents(config_dir, &contents)
}

pub(crate) fn configured_reference_path(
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
pub fn resolve_reference_path(config_dir: &Path, reference: &ProjectReference) -> Option<PathBuf> {
    configured_reference_path(config_dir, reference).filter(|path| path.exists())
}

pub fn clone_reference(config_dir: &Path, reference: &ProjectReference) -> Result<PathBuf, String> {
    let git_url = reference
        .git
        .as_ref()
        .ok_or_else(|| "Reference has no git URL".to_string())?;

    let clone_dir = get_references_dir(config_dir).join(&reference.name);

    if let Some(parent) = clone_dir.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("Failed to create references directory: {}", e))?;
    }

    if clone_dir.exists() {
        return Ok(clone_dir);
    }

    let mut args = vec!["clone", "--depth", "1"];

    if let Some(ref branch) = reference.branch {
        args.push("--branch");
        args.push(branch);
    }

    args.push(git_url);
    args.push(clone_dir.to_str().unwrap_or_default());

    let output = cairn_common::git_command::git()
        .args(&args)
        .output()
        .map_err(|e| format!("Failed to run git clone: {}", e))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!("git clone failed: {}", stderr.trim()));
    }

    log::info!("Cloned reference '{}' to {:?}", reference.name, clone_dir);
    Ok(clone_dir)
}

pub fn refresh_reference(config_dir: &Path, reference: &ProjectReference) -> Result<(), String> {
    if reference.git.is_none() {
        return Err("Cannot refresh a local reference".to_string());
    }

    let clone_dir = get_references_dir(config_dir).join(&reference.name);

    if !clone_dir.exists() {
        return Err(format!("Reference '{}' not cloned yet", reference.name));
    }

    let output = cairn_common::git_command::git()
        .args(["pull"])
        .current_dir(&clone_dir)
        .output()
        .map_err(|e| format!("Failed to run git pull: {}", e))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!("git pull failed: {}", stderr.trim()));
    }

    log::info!("Refreshed reference '{}'", reference.name);
    Ok(())
}

pub fn remove_reference_clone(config_dir: &Path, name: &str) -> Result<(), String> {
    let clone_dir = get_references_dir(config_dir).join(name);

    if clone_dir.exists() {
        std::fs::remove_dir_all(&clone_dir)
            .map_err(|e| format!("Failed to remove reference clone: {}", e))?;
        log::info!("Removed reference clone '{}'", name);
    }

    Ok(())
}

pub fn list_reference_status(
    config_dir: &Path,
    references: &[ProjectReference],
) -> Vec<ReferenceStatus> {
    let contents = load_contents(config_dir);
    references
        .iter()
        .map(|r| {
            let resolved = resolve_reference_path(config_dir, r);
            let description = r
                .description
                .clone()
                .or_else(|| contents.0.get(&r.name).cloned())
                .unwrap_or_default();
            ReferenceStatus {
                name: r.name.clone(),
                description,
                reference_type: if r.git.is_some() {
                    ReferenceType::Git
                } else {
                    ReferenceType::Local
                },
                resolved_path: resolved.as_ref().map(|p| p.to_string_lossy().to_string()),
                exists: resolved.is_some(),
            }
        })
        .collect()
}

pub fn list_global_references(config_dir: &Path) -> Vec<GlobalReference> {
    let references_dir = get_references_dir(config_dir);
    if !references_dir.exists() {
        return Vec::new();
    }

    let contents = load_contents(config_dir);

    let entries = match std::fs::read_dir(&references_dir) {
        Ok(entries) => entries,
        Err(_) => return Vec::new(),
    };

    let mut results = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }

        let name = match path.file_name().and_then(|n| n.to_str()) {
            Some(n) => n.to_string(),
            None => continue,
        };

        // WHY: Git walks up to an enclosing repository from a plain directory.
        // Worktrees and submodules can use a .git file rather than a directory.
        let git_url = path
            .join(".git")
            .exists()
            .then(|| {
                cairn_common::git_command::git()
                    .args(["remote", "get-url", "origin"])
                    .current_dir(&path)
                    .output()
                    .ok()
                    .filter(|o| o.status.success())
                    .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            })
            .flatten();

        let description = contents.0.get(&name).cloned();

        results.push(GlobalReference {
            name,
            path: path.to_string_lossy().to_string(),
            git_url,
            description,
        });
    }

    results.sort_by(|a, b| a.name.cmp(&b.name));
    results
}

#[doc(hidden)]
pub fn build_references_prompt(config_dir: &Path, references: &[ProjectReference]) -> String {
    let contents = load_contents(config_dir);
    let mut lines = Vec::new();
    for reference in references {
        if let Some(resolved) = resolve_reference_path(config_dir, reference) {
            let desc = reference
                .description
                .as_deref()
                .or_else(|| contents.0.get(&reference.name).map(|s| s.as_str()))
                .unwrap_or(&reference.name);
            lines.push(format!(
                "- **{}** (`{}`): {}",
                reference.name,
                resolved.display(),
                desc
            ));
        } else {
            log::warn!(
                "Reference '{}' path does not exist, omitting from prompt",
                reference.name
            );
        }
    }

    if lines.is_empty() {
        return String::new();
    }

    let mut section = String::from("## Project References\n\n");
    section.push_str(
        "The following reference directories are available. \
         Search and read them with absolute paths.\n\n",
    );
    section.push_str(&lines.join("\n"));
    section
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
