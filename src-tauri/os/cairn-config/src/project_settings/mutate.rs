use std::io::Write;
use std::path::Path;
use std::sync::{Mutex, OnceLock};

use super::load::{
    parse_project_config_root, parse_project_settings_bytes, source_config_path,
    ProjectConfigError, ProjectConfigMigration,
};
use super::parse::{parse_project_settings, LegacyProjectSettingsFile};
use super::schema::{LiveAt, ProjectSettingsFile};
use crate::models::CheckCommand;
use crate::project_source::{ProjectConfigSource, Revision};

const MANAGED_TOP_LEVEL_KEYS: &[&str] = &[
    "setupCommands",
    "terminalCommands",
    "checks",
    "extraInputs",
    "defaultBranch",
    "references",
    "materialization",
    "scratch",
    "requires",
    "worktree",
    "models",
    "mcpServers",
    "contextualPackages",
    "landing",
    "previews",
    "pinBumps",
    "approvedCommands",
    "checkBudgets",
    "batchedMerge",
    "publish",
    "contribution",
    "liveAt",
    "ciCommands",
    "copyFiles",
];

static PROJECT_SETTINGS_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

pub struct PreparedProjectSettings<T> {
    pub output: T,
    pub bytes: Option<Vec<u8>>,
}

pub fn prepare_project_settings<T>(
    source: &ProjectConfigSource<'_>,
    mutate: impl FnOnce(&mut ProjectSettingsFile) -> Result<T, String>,
) -> Result<PreparedProjectSettings<T>, ProjectConfigError> {
    let path = source_config_path(source);
    let original = crate::project_source::resolve(source, Revision::Live)
        .map_err(|error| ProjectConfigError::Read {
            path: path.clone(),
            source: error.to_string(),
        })?
        .bytes;
    let existing_nonempty = original
        .as_deref()
        .is_some_and(|bytes| !bytes.iter().all(u8::is_ascii_whitespace));
    let (mut settings, migration) = if existing_nonempty {
        parse_project_settings_bytes(&path, original.as_deref().unwrap())?
    } else {
        (
            ProjectSettingsFile::default(),
            ProjectConfigMigration::Current,
        )
    };
    let before = serde_yaml::to_value(&settings).map_err(|error| ProjectConfigError::Render {
        path: path.clone(),
        source: error.to_string(),
    })?;
    let had_tier_grid = settings.has_tier_grid();
    let value = mutate(&mut settings).map_err(|source| ProjectConfigError::Mutation {
        path: path.clone(),
        source,
    })?;
    let after = serde_yaml::to_value(&settings).map_err(|error| ProjectConfigError::Render {
        path: path.clone(),
        source: error.to_string(),
    })?;
    let retired_tier_grid = had_tier_grid && !settings.has_tier_grid();

    if before == after && migration == ProjectConfigMigration::Current && !retired_tier_grid {
        return Ok(PreparedProjectSettings {
            output: value,
            bytes: None,
        });
    }

    let rendered = render_settings_yaml(&path, original.as_deref(), existing_nonempty, &settings)?;
    parse_project_settings_bytes(&path, rendered.as_bytes())?;
    if original.as_deref() == Some(rendered.as_bytes()) {
        return Ok(PreparedProjectSettings {
            output: value,
            bytes: None,
        });
    }
    if let Some(original) = original.as_deref() {
        guard_destructive_change(&path, original, rendered.as_bytes())?;
    }

    Ok(PreparedProjectSettings {
        output: value,
        bytes: Some(rendered.into_bytes()),
    })
}

pub const PROJECT_SETTINGS_KEYS: &[&str] = &[
    "setupCommands",
    "terminalCommands",
    "checks",
    "extraInputs",
    "defaultBranch",
    "references",
    "materialization",
    "tierDefaults",
    "activeBackend",
    "backends",
    "models",
    "mcpServers",
    "contextualPackages",
    "pinBumps",
    "approvedCommands",
    "landing",
    "scratch",
    "requires",
    "checkBudgets",
    "batchedMerge",
    "publish",
    "contribution",
    "liveAt",
];

pub fn validate_workspace_settings_field(
    key: &str,
    value: &serde_json::Value,
) -> Result<(), String> {
    if !PROJECT_SETTINGS_KEYS.contains(&key) {
        return Err(format!("unknown config field '{key}'"));
    }
    if value.is_null() {
        return Ok(());
    }
    if key == "liveAt" {
        return match value.as_str() {
            Some(raw) if LiveAt::parse(Some(raw)).is_ok() => Ok(()),
            _ => Err(format!(
                "liveAt is one of {}; got {value}",
                LiveAt::VALUES.join(", ")
            )),
        };
    }
    let content = serde_yaml::to_string(&serde_json::json!({key:value}))
        .map_err(|error| error.to_string())?;
    let (settings, _) = parse_project_settings(&content)?;
    if !settings.unsupported_checks.is_empty() {
        return Err(format!(
            "new check declarations contain unsupported fields or vocabulary: {:?}",
            settings.unsupported_checks
        ));
    }
    let mut ignored = Vec::new();
    let _: LegacyProjectSettingsFile =
        serde_ignored::deserialize(serde_yaml::Deserializer::from_str(&content), |path| {
            ignored.push(path.to_string())
        })
        .map_err(|error| error.to_string())?;
    if key == "checks" {
        if let Some(checks) = value.as_object() {
            for (name, check) in checks {
                let content = serde_yaml::to_string(check).map_err(|error| error.to_string())?;
                let _: CheckCommand = serde_ignored::deserialize(
                    serde_yaml::Deserializer::from_str(&content),
                    |path| ignored.push(format!("checks.{name}.{path}")),
                )
                .map_err(|error| error.to_string())?;
            }
        }
    }
    if ignored.is_empty() {
        Ok(())
    } else {
        Err(format!("unknown config field(s): {}", ignored.join(", ")))
    }
}

pub fn prepare_project_settings_document<T>(
    source: &ProjectConfigSource<'_>,
    mutate: impl FnOnce(&mut serde_yaml::Mapping) -> Result<T, String>,
) -> Result<PreparedProjectSettings<T>, ProjectConfigError> {
    let path = source_config_path(source);
    let original = crate::project_source::resolve(source, Revision::Live)
        .map_err(|error| ProjectConfigError::Read {
            path: path.clone(),
            source: error.to_string(),
        })?
        .bytes;
    let mut root = match original.as_deref() {
        Some(bytes) => {
            parse_project_settings_bytes(&path, bytes)?;
            match parse_project_config_root(&path, bytes)?.1 {
                serde_yaml::Value::Mapping(root) => root,
                _ => serde_yaml::Mapping::new(),
            }
        }
        None => serde_yaml::Mapping::new(),
    };
    let before = root.clone();
    let output = mutate(&mut root).map_err(|source| ProjectConfigError::Mutation {
        path: path.clone(),
        source,
    })?;
    if root == before {
        return Ok(PreparedProjectSettings {
            output,
            bytes: None,
        });
    }
    let rendered = if let Some(original) = original.as_deref().filter(|bytes| !bytes.is_empty()) {
        let original = std::str::from_utf8(original).expect("validated UTF-8");
        crate::yaml_edit::merge_into_yaml(original, &root, PROJECT_SETTINGS_KEYS)
    } else {
        serde_yaml::to_string(&root).map_err(|error| error.to_string())
    }
    .map_err(|source| ProjectConfigError::Render {
        path: path.clone(),
        source,
    })?;
    parse_project_settings_bytes(&path, rendered.as_bytes())?;
    Ok(PreparedProjectSettings {
        output,
        bytes: Some(rendered.into_bytes()),
    })
}

pub fn mutate_project_settings<T>(
    source: &ProjectConfigSource<'_>,
    mutate: impl FnOnce(&mut ProjectSettingsFile) -> Result<T, String>,
) -> Result<T, ProjectConfigError> {
    let result = mutate_project_settings_inner(source, mutate);
    if let Err(error) = &result {
        log::error!("{error}");
    }
    result
}

fn mutate_project_settings_inner<T>(
    source: &ProjectConfigSource<'_>,
    mutate: impl FnOnce(&mut ProjectSettingsFile) -> Result<T, String>,
) -> Result<T, ProjectConfigError> {
    let lock = PROJECT_SETTINGS_LOCK.get_or_init(|| Mutex::new(()));
    let _guard = lock
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let ProjectConfigSource::InTree {
        checkout: project_path,
    } = source
    else {
        return Err(ProjectConfigError::Mutation { path: source_config_path(source), source: "Workspace settings must be published through the authenticated config-store transaction".into() });
    };
    let path = source_config_path(source);
    let prepared = prepare_project_settings(source, mutate)?;
    let Some(rendered) = prepared.bytes else {
        return Ok(prepared.output);
    };
    crate::ensure_project_config_write_allowed(Some(project_path)).map_err(|source| {
        ProjectConfigError::Mutation {
            path: path.clone(),
            source,
        }
    })?;
    let parent = path.parent().expect("project config always has a parent");
    std::fs::create_dir_all(parent).map_err(|error| ProjectConfigError::Persist {
        path: path.clone(),
        source: format!("failed to create config directory: {error}"),
    })?;
    let mut temporary =
        tempfile::NamedTempFile::new_in(parent).map_err(|error| ProjectConfigError::Persist {
            path: path.clone(),
            source: format!("failed to create temporary file: {error}"),
        })?;
    temporary
        .write_all(rendered.as_slice())
        .and_then(|()| temporary.as_file().sync_all())
        .map_err(|error| ProjectConfigError::Persist {
            path: path.clone(),
            source: format!("failed to write and sync temporary file: {error}"),
        })?;
    temporary
        .persist(&path)
        .map_err(|error| ProjectConfigError::Persist {
            path: path.clone(),
            source: format!("failed to atomically replace config: {}", error.error),
        })?;

    Ok(prepared.output)
}

#[cfg(any(test, feature = "test-utils"))]
pub fn save_project_settings(
    source: &ProjectConfigSource<'_>,
    settings: &ProjectSettingsFile,
) -> Result<(), String> {
    mutate_project_settings(source, |current| {
        *current = settings.clone();
        Ok(())
    })
    .map_err(|error| error.to_string())
}

fn settings_document(
    path: &Path,
    settings: &ProjectSettingsFile,
) -> Result<serde_yaml::Value, ProjectConfigError> {
    let mut document =
        serde_yaml::to_value(settings).map_err(|error| ProjectConfigError::Render {
            path: path.to_path_buf(),
            source: error.to_string(),
        })?;
    if settings.unsupported_checks.is_empty() {
        return Ok(document);
    }
    let serde_yaml::Value::Mapping(root) = &mut document else {
        return Ok(document);
    };
    let checks = root
        .entry(serde_yaml::Value::String("checks".to_string()))
        .or_insert_with(|| serde_yaml::Value::Mapping(Default::default()));
    if let serde_yaml::Value::Mapping(checks) = checks {
        for (name, unsupported) in &settings.unsupported_checks {
            checks
                .entry(serde_yaml::Value::String(name.clone()))
                .or_insert_with(|| unsupported.declared.clone());
        }
    }
    Ok(document)
}

fn render_settings_yaml(
    path: &Path,
    original: Option<&[u8]>,
    existing_nonempty: bool,
    settings: &ProjectSettingsFile,
) -> Result<String, ProjectConfigError> {
    let target_value = settings_document(path, settings)?;
    let target_mapping = match &target_value {
        serde_yaml::Value::Mapping(m) => m,
        _ => {
            return Err(ProjectConfigError::Render {
                path: path.to_path_buf(),
                source: "project settings did not serialize to a mapping".to_string(),
            })
        }
    };

    if existing_nonempty {
        let original = std::str::from_utf8(original.expect("nonempty content must exist"))
            .map_err(|error| ProjectConfigError::InvalidUtf8 {
                path: path.to_path_buf(),
                source: error.to_string(),
            })?;
        return crate::yaml_edit::merge_into_yaml(original, target_mapping, MANAGED_TOP_LEVEL_KEYS)
            .map_err(|error| ProjectConfigError::Render {
                path: path.to_path_buf(),
                source: format!("comment-preserving merge refused the existing document: {error}"),
            });
    }

    let yaml =
        serde_yaml::to_string(&target_value).map_err(|error| ProjectConfigError::Render {
            path: path.to_path_buf(),
            source: error.to_string(),
        })?;
    Ok(format!("# Cairn Project Configuration\n{}", yaml))
}

pub(super) fn guard_destructive_change(
    path: &Path,
    before: &[u8],
    after: &[u8],
) -> Result<(), ProjectConfigError> {
    fn non_comment_lines(bytes: &[u8]) -> usize {
        String::from_utf8_lossy(bytes)
            .lines()
            .filter(|line| {
                let line = line.trim();
                !line.is_empty() && !line.starts_with('#')
            })
            .count()
    }
    let before_lines = non_comment_lines(before);
    let after_lines = non_comment_lines(after);
    let removes_half_lines = before_lines >= 20 && after_lines.saturating_mul(2) <= before_lines;
    let removes_half_bytes = before.len() >= 1024 && after.len().saturating_mul(2) <= before.len();
    if removes_half_lines || removes_half_bytes {
        return Err(ProjectConfigError::DestructiveChange {
            path: path.to_path_buf(),
            before_lines,
            after_lines,
            before_bytes: before.len(),
            after_bytes: after.len(),
        });
    }
    Ok(())
}

pub fn default_project_config_template() -> &'static str {
    r#"# Cairn Project Configuration
#
# This file configures how Cairn works with this project.
# InTree projects share this file through repository version control.
# Workspace projects publish it through the project settings resource.
#
# Build-cell population: control which gitignored content is pre-populated.
# Paths matching 'copy' patterns are copied from the main repo into each cell.
# Unmatched paths are skipped — setup commands handle the rest.
#
# materialization:
#   populate:
#     copy:
#       - ".env"
#       - ".env.*"

# Commands to run when setting up a new worktree
# setupCommands:
#   - npm install

# Quick-access terminal commands
# terminalCommands:
#   - name: Dev Server
#     command: npm run dev
#   - name: Tests (watch)
#     command: npm test -- --watch

# Default branch for the project (defaults to 'main')
# defaultBranch: main

# External reference repositories and directories
# references:
#   - name: docs
#     git: https://github.com/org/docs.git
#     description: Project documentation
#   - name: specs
#     path: ~/Documents/specs
#     description: Hardware specifications
"#
}

pub fn create_default_project_config(project_path: &Path) -> Result<(), String> {
    let path = crate::project_source::live_config_path(project_path);

    if path.exists() {
        return Ok(());
    }

    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("Failed to create .cairn directory: {}", e))?;
    }

    std::fs::write(&path, default_project_config_template())
        .map_err(|e| format!("Failed to write project config template: {}", e))
}
