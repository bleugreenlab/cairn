use parking_lot::ReentrantMutex;
use std::io::Write;
use std::path::PathBuf;
use std::sync::OnceLock;

use crate::models::Settings;

use super::migration::retire_grid_in;
use super::schema::SettingsFile;

// WHY: a durability_warning arrives after the replacement committed, so it is
// never grounds to reapply a drain clear; reconcile the persisted receipt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitOutcome<T> {
    pub value: T,
    pub durability_warning: Option<String>,
}

pub fn get_settings_path(config_dir: &std::path::Path) -> PathBuf {
    config_dir.join("settings.yaml")
}

pub fn settings_file_stamp(config_dir: &std::path::Path) -> Option<crate::file_memo::FileStamp> {
    crate::file_memo::FileStamp::of(&get_settings_path(config_dir))
}

const WORKSPACE_HEADER: &str = "# Cairn Workspace Settings";
static WORKSPACE_SETTINGS_LOCK: OnceLock<ReentrantMutex<()>> = OnceLock::new();

pub fn mutate_workspace_settings<T>(
    config_dir: &std::path::Path,
    commit_message: &str,
    mutate: impl FnOnce(&mut serde_yaml::Mapping) -> Result<T, String>,
) -> Result<T, String> {
    let outcome = mutate_workspace_settings_committed(config_dir, commit_message, mutate)?;
    if let Some(warning) = outcome.durability_warning {
        log::error!("Committed settings require durability reconciliation: {warning}");
    }
    Ok(outcome.value)
}

pub fn mutate_workspace_settings_committed<T>(
    config_dir: &std::path::Path,
    commit_message: &str,
    mutate: impl FnOnce(&mut serde_yaml::Mapping) -> Result<T, String>,
) -> Result<CommitOutcome<T>, String> {
    mutate_workspace_settings_with_sync(config_dir, commit_message, mutate, sync_settings_directory)
}

pub(super) fn mutate_workspace_settings_with_sync<T>(
    config_dir: &std::path::Path,
    commit_message: &str,
    mutate: impl FnOnce(&mut serde_yaml::Mapping) -> Result<T, String>,
    sync_directory: fn(&std::path::Path) -> Result<(), String>,
) -> Result<CommitOutcome<T>, String> {
    let lock = WORKSPACE_SETTINGS_LOCK.get_or_init(|| ReentrantMutex::new(()));
    let _guard = lock.lock();
    let path = get_settings_path(config_dir);

    let content = match std::fs::read_to_string(&path) {
        Ok(content) => Some(content),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(format!("Failed to read settings file: {error}")),
    };
    let mut root = match content.as_deref() {
        None => serde_yaml::Mapping::new(),
        Some(content) => match serde_yaml::from_str::<serde_yaml::Value>(content)
            .map_err(|error| format!("Failed to parse settings file: {error}"))?
        {
            serde_yaml::Value::Mapping(mapping) => mapping,
            serde_yaml::Value::Null => serde_yaml::Mapping::new(),
            _ => return Err("settings file root is not a mapping".to_string()),
        },
    };
    let original = root.clone();
    let result = mutate(&mut root)?;

    if root == original {
        // WHY: a reload must be able to finish the directory sync an earlier
        // replacement reported failing, even with no new edits.
        let durability_warning = if content.is_some() {
            sync_directory(config_dir).err()
        } else {
            None
        };
        return Ok(CommitOutcome {
            value: result,
            durability_warning,
        });
    }

    std::fs::create_dir_all(config_dir)
        .map_err(|error| format!("Failed to create config directory: {error}"))?;
    let yaml = serde_yaml::to_string(&root)
        .map_err(|error| format!("Failed to serialize settings: {error}"))?;
    let mut temporary = tempfile::NamedTempFile::new_in(config_dir)
        .map_err(|error| format!("Failed to create temporary settings file: {error}"))?;
    write!(temporary, "{WORKSPACE_HEADER}\n{yaml}")
        .map_err(|error| format!("Failed to write temporary settings file: {error}"))?;
    temporary
        .as_file()
        .sync_all()
        .map_err(|error| format!("Failed to sync temporary settings file: {error}"))?;
    // WHY: persist is the commit point; every later failure carries committed
    // evidence rather than a pre-commit error.
    temporary
        .persist(&path)
        .map_err(|error| format!("Failed to replace settings file: {}", error.error))?;

    let durability_warning = sync_directory(config_dir).err();
    crate::commit_and_maybe_push(
        std::slice::from_ref(&path),
        commit_message,
        Some(config_dir),
    );
    Ok(CommitOutcome {
        value: result,
        durability_warning,
    })
}

#[cfg(unix)]
pub(super) fn sync_settings_directory(config_dir: &std::path::Path) -> Result<(), String> {
    std::fs::File::open(config_dir)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| {
            format!("settings replacement committed but directory sync failed: {error}")
        })
}

// WHY: std has no portable directory fsync, so only Unix syncs the parent.
#[cfg(not(unix))]
pub(super) fn sync_settings_directory(_config_dir: &std::path::Path) -> Result<(), String> {
    Ok(())
}

pub fn load_settings(config_dir: &std::path::Path) -> Settings {
    match load_settings_snapshot(config_dir) {
        Ok(settings) => settings,
        Err(e) => {
            log::info!("Using default settings: {}", e);
            SettingsFile::default().to_settings()
        }
    }
}

pub fn settings_revision(root: &serde_yaml::Mapping) -> Result<String, String> {
    use sha2::{Digest, Sha256};
    let yaml = serde_yaml::to_string(root)
        .map_err(|error| format!("Failed to serialize settings revision: {error}"))?;
    Ok(hex::encode(Sha256::digest(yaml.as_bytes())))
}

pub fn load_settings_snapshot(config_dir: &std::path::Path) -> Result<Settings, String> {
    let (file, revision) = load_settings_file_with_revision(config_dir)?;
    let mut settings = file.to_settings();
    settings.revision = revision;
    Ok(settings)
}

pub fn load_settings_file_with_revision(
    config_dir: &std::path::Path,
) -> Result<(SettingsFile, String), String> {
    let content = match std::fs::read_to_string(get_settings_path(config_dir)) {
        Ok(content) => content,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(format!("Failed to read settings file: {error}")),
    };
    let root = match serde_yaml::from_str::<serde_yaml::Value>(&content)
        .map_err(|error| format!("Failed to parse settings file: {error}"))?
    {
        serde_yaml::Value::Mapping(root) => root,
        serde_yaml::Value::Null => serde_yaml::Mapping::new(),
        _ => return Err("settings file root is not a mapping".to_string()),
    };
    let file: SettingsFile = if root.is_empty() {
        SettingsFile::default()
    } else {
        // WHY: the text deserializer accepts the YAML scalar-to-string coercions
        // command arguments rely on; the parsed Value would reject them.
        serde_yaml::from_str(&content)
            .map_err(|error| format!("Failed to parse settings file: {error}"))?
    };
    Ok((file, settings_revision(&root)?))
}

pub fn with_settings_revision<T>(
    config_dir: &std::path::Path,
    expected: Option<&str>,
    apply: impl FnOnce() -> Result<T, String>,
) -> Result<T, String> {
    let lock = WORKSPACE_SETTINGS_LOCK.get_or_init(|| ReentrantMutex::new(()));
    let _guard = lock.lock();
    if let Some(expected) = expected {
        let current = load_settings_snapshot(config_dir)?.revision;
        if expected != current {
            return Err(format!(
                "settings revision conflict: current revision is {current}"
            ));
        }
    }
    apply()
}

pub fn check_settings_revision(
    root: &serde_yaml::Mapping,
    expected: Option<&str>,
) -> Result<(), String> {
    if let Some(expected) = expected {
        let current = settings_revision(root)?;
        if expected != current {
            return Err(format!(
                "settings revision conflict: current revision is {current}"
            ));
        }
    }
    Ok(())
}

pub fn load_settings_file(config_dir: &std::path::Path) -> Result<SettingsFile, String> {
    let path = get_settings_path(config_dir);

    let content = match std::fs::read_to_string(&path) {
        Ok(content) => content,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(SettingsFile::default())
        }
        Err(error) => return Err(format!("Failed to read settings file: {error}")),
    };

    serde_yaml::from_str(&content).map_err(|e| format!("Failed to parse settings file: {}", e))
}

pub(super) const SETTINGS_DTO_KEYS: &[&str] = &[
    "models",
    "enabledProviders",
    "decisionModel",
    "imageModel",
    "speechModel",
    "embeddingModel",
    "defaultRecipe",
    "branchPrefix",
    "maxThinkingTokens",
    "mergeType",
    "pullOnMerge",
    "orphanCleanupDays",
    "repoTargetSweepDays",
    "bugReports",
    "thinkingDisplayMode",
    "transcriptTextSize",
    "transcriptDensity",
    "logLevel",
    "logRetentionDays",
    "maxConcurrentExecutions",
    "maxPacedExecutions",
    "maxOpenChildrenPerThread",
    "maxOpenPrsPerThread",
    "threadCompactThreshold",
    "seedBudgetTokens",
    "seedEras",
    "externalReplies",
    "openrouterRouting",
    "routeCallsViaOpenRouter",
    "channels",
    "privateDedicatedProcessCapacity",
    "updates",
    "subscriptionFees",
    "defaultModel",
    "preferredModels",
    "autoStartJobs",
];

pub(super) fn merge_settings_keys(
    config_dir: &std::path::Path,
    root: &mut serde_yaml::Mapping,
    settings: &Settings,
) -> Result<(), String> {
    let target = serde_yaml::to_value(SettingsFile::from_settings(settings))
        .map_err(|error| format!("Failed to serialize settings: {error}"))?;
    let target = target
        .as_mapping()
        .ok_or_else(|| "serialized settings root is not a mapping".to_string())?;
    for name in SETTINGS_DTO_KEYS {
        let key = serde_yaml::Value::String((*name).to_string());
        match target.get(&key) {
            Some(value) => {
                root.insert(key, value.clone());
            }
            None => {
                root.remove(&key);
            }
        }
    }
    // WHY: until `models` is written the tier grid is the only record of the
    // user's model choices, and the one-time conversion still reads it.
    retire_grid_in(config_dir, root)?;
    Ok(())
}

pub fn save_settings(config_dir: &std::path::Path, settings: &Settings) -> Result<(), String> {
    mutate_workspace_settings(config_dir, "cairn: update settings", |root| {
        merge_settings_keys(config_dir, root, settings)
    })
}
