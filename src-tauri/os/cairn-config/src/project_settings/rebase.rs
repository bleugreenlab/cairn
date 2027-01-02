use std::path::Path;

use super::load::{parse_project_config_root, parse_project_settings_bytes, ProjectConfigError};
use super::mutate::PROJECT_SETTINGS_KEYS;

#[derive(Debug)]
pub enum SettingsRebaseError {
    Conflict(Vec<String>),
    Invalid(ProjectConfigError),
}

fn whole_document_keys(document: &serde_yaml::Mapping) -> Vec<&str> {
    PROJECT_SETTINGS_KEYS
        .iter()
        .copied()
        .chain(document.keys().filter_map(serde_yaml::Value::as_str))
        .collect()
}

pub fn rebase_project_settings(
    path: &Path,
    base: Option<&[u8]>,
    ours: &[u8],
    head: Option<&[u8]>,
) -> Result<Option<Vec<u8>>, SettingsRebaseError> {
    fn nonempty(bytes: Option<&[u8]>) -> Option<&[u8]> {
        bytes.filter(|bytes| !bytes.iter().all(u8::is_ascii_whitespace))
    }
    let root = |bytes: Option<&[u8]>| -> Result<serde_yaml::Mapping, SettingsRebaseError> {
        Ok(match nonempty(bytes) {
            Some(bytes) => match parse_project_config_root(path, bytes)
                .map_err(SettingsRebaseError::Invalid)?
                .1
            {
                serde_yaml::Value::Mapping(root) => root,
                _ => serde_yaml::Mapping::new(),
            },
            None => serde_yaml::Mapping::new(),
        })
    };
    let (base_root, ours_root, head_root) = (root(base)?, root(Some(ours))?, root(head)?);
    let mut conflicts = Vec::new();
    let merged = merge_settings_mappings("", &base_root, &ours_root, &head_root, &mut conflicts);
    if !conflicts.is_empty() {
        return Err(SettingsRebaseError::Conflict(conflicts));
    }
    if merged == head_root {
        return Ok(None);
    }
    let rendered = match nonempty(head) {
        Some(head) => {
            let head = std::str::from_utf8(head).expect("parsed as UTF-8 above");
            crate::yaml_edit::merge_into_yaml(head, &merged, &whole_document_keys(&head_root))
        }
        None => serde_yaml::to_string(&merged).map_err(|error| error.to_string()),
    }
    .map_err(|source| {
        SettingsRebaseError::Invalid(ProjectConfigError::Render {
            path: path.to_path_buf(),
            source,
        })
    })?;
    parse_project_settings_bytes(path, rendered.as_bytes())
        .map_err(SettingsRebaseError::Invalid)?;
    Ok(Some(rendered.into_bytes()))
}

fn merge_settings_mappings(
    prefix: &str,
    base: &serde_yaml::Mapping,
    ours: &serde_yaml::Mapping,
    theirs: &serde_yaml::Mapping,
    conflicts: &mut Vec<String>,
) -> serde_yaml::Mapping {
    let mut merged = serde_yaml::Mapping::new();
    for key in theirs
        .keys()
        .chain(ours.keys().filter(|key| !theirs.contains_key(*key)))
    {
        let label = match key {
            serde_yaml::Value::String(key) => key.clone(),
            other => serde_yaml::to_string(other)
                .unwrap_or_default()
                .trim()
                .to_owned(),
        };
        let path = if prefix.is_empty() {
            label
        } else {
            format!("{prefix}.{label}")
        };
        if let Some(value) = merge_settings_value(
            path,
            base.get(key),
            ours.get(key),
            theirs.get(key),
            conflicts,
        ) {
            merged.insert(key.clone(), value);
        }
    }
    merged
}

fn merge_settings_value(
    path: String,
    base: Option<&serde_yaml::Value>,
    ours: Option<&serde_yaml::Value>,
    theirs: Option<&serde_yaml::Value>,
    conflicts: &mut Vec<String>,
) -> Option<serde_yaml::Value> {
    if ours == base {
        return theirs.cloned();
    }
    if theirs == base || theirs == ours {
        return ours.cloned();
    }
    if path == "contribution" {
        conflicts.push(path);
        return theirs.cloned();
    }
    match (base, ours, theirs) {
        (
            None | Some(serde_yaml::Value::Mapping(_)),
            Some(serde_yaml::Value::Mapping(ours)),
            Some(serde_yaml::Value::Mapping(theirs)),
        ) => {
            let empty = serde_yaml::Mapping::new();
            let base = base
                .and_then(serde_yaml::Value::as_mapping)
                .unwrap_or(&empty);
            Some(serde_yaml::Value::Mapping(merge_settings_mappings(
                &path, base, ours, theirs, conflicts,
            )))
        }
        _ => {
            conflicts.push(path);
            theirs.cloned()
        }
    }
}
