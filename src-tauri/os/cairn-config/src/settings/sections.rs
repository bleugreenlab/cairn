use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;

use super::workspace::{load_settings_file, mutate_workspace_settings};

pub fn load_voice_preferences(config_dir: &std::path::Path) -> crate::voice::VoicePreferences {
    load_settings_file(config_dir)
        .ok()
        .and_then(|file| file.voice)
        .unwrap_or_default()
}

pub fn set_voice_preferences(
    config_dir: &std::path::Path,
    preferences: &crate::voice::VoicePreferences,
) -> Result<(), String> {
    mutate_workspace_settings(config_dir, "cairn: update voice settings", |root| {
        root.insert(
            serde_yaml::Value::String("voice".to_string()),
            serde_yaml::to_value(preferences)
                .map_err(|error| format!("Failed to serialize voice settings: {error}"))?,
        );
        Ok(())
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UnfencedExecutor {
    pub executor_id: String,
    pub device_id: String,
    pub enrolled_at: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArchiveSettings {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hot_window_days: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub db_budget_gb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimate_bytes_per_event_row: Option<u64>,
}

pub const DEFAULT_HOT_WINDOW_DAYS: u32 = 30;
pub const DEFAULT_DB_BUDGET_GB: u64 = 30;

impl ArchiveSettings {
    pub fn hot_window_days(&self) -> u32 {
        self.hot_window_days.unwrap_or(DEFAULT_HOT_WINDOW_DAYS)
    }

    pub fn hot_window_secs(&self) -> i64 {
        i64::from(self.hot_window_days()) * 86_400
    }

    pub fn db_budget_bytes(&self) -> i64 {
        self.db_budget_gb
            .unwrap_or(DEFAULT_DB_BUDGET_GB)
            .saturating_mul(1_000_000_000)
            .min(i64::MAX as u64) as i64
    }

    pub fn root(&self, home: &std::path::Path) -> std::path::PathBuf {
        match self
            .path
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty())
        {
            Some(path) => match path.strip_prefix("~/") {
                Some(rest) => dirs::home_dir()
                    .map(|dir| dir.join(rest))
                    .unwrap_or_else(|| std::path::PathBuf::from(path)),
                None => std::path::PathBuf::from(path),
            },
            None => home.join("archive"),
        }
    }
}

pub fn load_archive_settings(config_dir: &std::path::Path) -> ArchiveSettings {
    read_archive_strict(config_dir).unwrap_or_default()
}

pub fn read_archive_strict(config_dir: &std::path::Path) -> Result<ArchiveSettings, String> {
    Ok(load_settings_file(config_dir)?.archive.unwrap_or_default())
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventLogSettings {
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub retention: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch_timeout: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_dispatch_age: Option<String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub wake_settle: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake_max_window: Option<String>,
}

pub fn load_event_log_settings(config_dir: &std::path::Path) -> EventLogSettings {
    load_settings_file(config_dir)
        .ok()
        .and_then(|file| file.event_log)
        .unwrap_or_default()
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpEndpointSettings {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public_url: Option<String>,
}

pub fn load_mcp_public_url(config_dir: &std::path::Path) -> Option<String> {
    load_settings_file(config_dir)
        .ok()
        .and_then(|file| file.mcp)
        .and_then(|mcp| mcp.public_url)
        .map(|url| url.trim().to_string())
        .filter(|url| !url.is_empty())
}

pub fn load_browser_network_sensitive_names(config_dir: &std::path::Path) -> Vec<String> {
    load_settings_file(config_dir)
        .ok()
        .and_then(|file| file.browser_network_sensitive_names)
        .unwrap_or_default()
}

pub fn load_sandbox_deny_read(config_dir: &std::path::Path) -> Vec<PathBuf> {
    let configured = load_settings_file(config_dir)
        .ok()
        .and_then(|f| f.sandbox_deny_read);
    match configured {
        Some(paths) => paths.iter().map(|p| expand_home(p)).collect(),
        None => cairn_sandbox::default_deny_read(),
    }
}

pub fn load_accepted_fence_commands(config_dir: &std::path::Path) -> HashMap<String, Vec<String>> {
    load_settings_file(config_dir)
        .ok()
        .and_then(|f| f.accepted_fence_commands)
        .unwrap_or_default()
}

pub(super) const UNFENCED_EXECUTORS_KEY: &str = "unfencedExecutors";

pub fn load_unfenced_executors(
    config_dir: &std::path::Path,
) -> Result<Vec<UnfencedExecutor>, String> {
    load_settings_file(config_dir)
        .map(|file| file.unfenced_executors.unwrap_or_default())
        .map_err(|_| "Cannot read the unfenced executor settings".into())
}

pub fn mutate_unfenced_executors<T>(
    config_dir: &std::path::Path,
    mutate: impl FnOnce(&mut Vec<UnfencedExecutor>) -> Result<T, String>,
) -> Result<T, String> {
    mutate_workspace_settings(config_dir, "cairn: update settings", |root| {
        let key = serde_yaml::Value::String(UNFENCED_EXECUTORS_KEY.to_string());
        let mut entries: Vec<UnfencedExecutor> = match root.get(&key).cloned() {
            Some(value) if !value.is_null() => serde_yaml::from_value(value)
                .map_err(|error| format!("Failed to parse unfenced executors: {error}"))?,
            None | Some(_) => Vec::new(),
        };
        let result = mutate(&mut entries)?;
        if entries.is_empty() {
            root.remove(&key);
        } else {
            root.insert(
                key,
                serde_yaml::to_value(entries)
                    .map_err(|error| format!("Failed to serialize unfenced executors: {error}"))?,
            );
        }
        Ok(result)
    })
}

pub fn set_accepted_fence_command(
    config_dir: &std::path::Path,
    project_id: &str,
    command: &str,
    accepted: bool,
) -> Result<(), String> {
    let command = command.trim().to_string();
    mutate_workspace_settings(config_dir, "cairn: update settings", |root| {
        let key = serde_yaml::Value::String("acceptedFenceCommands".to_string());
        let mut map: HashMap<String, Vec<String>> = match root.get(&key).cloned() {
            None | Some(serde_yaml::Value::Null) => HashMap::new(),
            Some(value) => serde_yaml::from_value(value)
                .map_err(|error| format!("Failed to parse accepted fence commands: {error}"))?,
        };
        let entry = map.entry(project_id.to_string()).or_default();
        entry.retain(|existing| existing != &command);
        if accepted && !command.is_empty() {
            entry.push(command.clone());
        }
        if entry.is_empty() {
            map.remove(project_id);
        }
        root.insert(
            key,
            serde_yaml::to_value(map)
                .map_err(|error| format!("Failed to serialize accepted fence commands: {error}"))?,
        );
        Ok(())
    })
}

const SERVED_API_KEY: &str = "servedApi";

pub fn load_zero_data_retention_providers(config_dir: &std::path::Path) -> Vec<String> {
    load_settings_file(config_dir)
        .ok()
        .and_then(|file| file.zero_data_retention_providers)
        .unwrap_or_default()
}

pub fn load_served_api(config_dir: &std::path::Path) -> crate::served_api::ServedApiSettings {
    load_settings_file(config_dir)
        .ok()
        .and_then(|file| file.served_api)
        .unwrap_or_default()
}

pub fn set_served_api(
    config_dir: &std::path::Path,
    served_api: &crate::served_api::ServedApiSettings,
) -> Result<(), String> {
    served_api.validate()?;
    mutate_workspace_settings(config_dir, "cairn: update settings", |root| {
        let key = serde_yaml::Value::String(SERVED_API_KEY.to_string());
        if *served_api == crate::served_api::ServedApiSettings::default() {
            root.remove(&key);
        } else {
            root.insert(
                key,
                serde_yaml::to_value(served_api)
                    .map_err(|error| format!("Failed to serialize servedApi settings: {error}"))?,
            );
        }
        Ok(())
    })
}

const INFERENCE_KEY: &str = "inference";

pub fn load_inference(config_dir: &std::path::Path) -> crate::inference::InferenceSettings {
    load_settings_file(config_dir)
        .ok()
        .and_then(|file| file.inference)
        .unwrap_or_default()
}

pub fn set_inference(
    config_dir: &std::path::Path,
    inference: &crate::inference::InferenceSettings,
) -> Result<(), String> {
    inference.validate()?;
    mutate_workspace_settings(config_dir, "cairn: update settings", |root| {
        let key = serde_yaml::Value::String(INFERENCE_KEY.to_string());
        if *inference == crate::inference::InferenceSettings::default() {
            root.remove(&key);
        } else {
            root.insert(
                key,
                serde_yaml::to_value(inference)
                    .map_err(|error| format!("Failed to serialize inference settings: {error}"))?,
            );
        }
        Ok(())
    })
}

fn expand_home(path: &str) -> PathBuf {
    if let Some(rest) = path.strip_prefix("~/") {
        if let Some(home) = dirs::home_dir() {
            return home.join(rest);
        }
    }
    if path == "~" {
        if let Some(home) = dirs::home_dir() {
            return home;
        }
    }
    PathBuf::from(path)
}
