use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::allotment::{convert_decision_model, convert_tiers, Conversion, ModelsConfig};
use crate::models::Preset;

use super::schema::{non_blank, LegacyGrid, SettingsFile};
use super::workspace::{get_settings_path, load_settings_file, mutate_workspace_settings};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LegacyAgyBilling {
    pub tier: Option<crate::models::AgySubscriptionTier>,
    pub plan_choice: Option<String>,
}

pub fn migrate_legacy_agy_billing(
    config_dir: &std::path::Path,
    dedicated_billing: bool,
) -> Result<Option<LegacyAgyBilling>, String> {
    let file = load_settings_file(config_dir)?;
    if file.agy_subscription_tier.is_none()
        && file.agy_plan_choice.is_none()
        && (!dedicated_billing || file.legacy_agy_billing.is_none())
    {
        return Ok(file.legacy_agy_billing);
    }

    mutate_workspace_settings(
        config_dir,
        "cairn: migrate legacy Antigravity billing",
        |root| {
            let file: SettingsFile =
                serde_yaml::from_value(serde_yaml::Value::Mapping(root.clone()))
                    .map_err(|error| format!("Failed to parse settings: {error}"))?;
            root.remove(serde_yaml::Value::String("agySubscriptionTier".into()));
            root.remove(serde_yaml::Value::String("agyPlanChoice".into()));
            if dedicated_billing {
                root.remove(serde_yaml::Value::String("legacyAgyBilling".into()));
                return Ok(None);
            }
            let billing = file.legacy_agy_billing.or_else(|| {
                (file.agy_subscription_tier.is_some() || file.agy_plan_choice.is_some()).then_some(
                    LegacyAgyBilling {
                        tier: file.agy_subscription_tier,
                        plan_choice: file.agy_plan_choice,
                    },
                )
            });
            if let Some(billing) = &billing {
                root.insert(
                    serde_yaml::Value::String("legacyAgyBilling".into()),
                    serde_yaml::to_value(billing).map_err(|error| error.to_string())?,
                );
            }
            Ok(billing)
        },
    )
}

pub fn convert_settings_tiers(file: &SettingsFile, enabled: &[String]) -> Conversion {
    let mut conversion = convert_tiers(
        &file.legacy_grid().as_tiers(),
        enabled,
        non_blank(&file.decision_model).as_deref(),
    );
    let skipped = cells_of_disabled_providers(file.backends.as_ref(), enabled);
    conversion
        .models
        .conversion_notes
        .extend(skipped.iter().cloned());
    conversion.notes.extend(skipped);
    conversion
}

fn cells_of_disabled_providers(
    backends: Option<&HashMap<String, HashMap<String, Preset>>>,
    enabled: &[String],
) -> Vec<String> {
    let Some(backends) = backends else {
        return Vec::new();
    };
    let mut skipped: Vec<(&String, Vec<String>)> = backends
        .iter()
        .filter(|(backend, _)| !enabled.contains(backend))
        .filter_map(|(backend, tiers)| {
            let mut cells: Vec<String> = tiers
                .iter()
                .map(|(tier, preset)| format!("{tier} {}", preset.model.as_str()))
                .collect();
            cells.sort();
            (!cells.is_empty()).then_some((backend, cells))
        })
        .collect();
    skipped.sort();
    skipped
        .into_iter()
        .map(|(backend, cells)| {
            format!(
                "{backend} is not enabled, so its cells were not converted ({}); add them on the Models page if you enable it",
                cells.join(", ")
            )
        })
        .collect()
}

const MODELS_KEY: &str = "models";

const TIER_GRID_KEYS: &[&str] = &["tierDefaults", "tiers", "backends", "activeBackend"];

pub fn migrate_models(
    config_dir: &std::path::Path,
    enabled: &[String],
) -> Result<Option<Vec<String>>, String> {
    mutate_workspace_settings(config_dir, "cairn: convert tiers to model pools", |root| {
        let key = serde_yaml::Value::String(MODELS_KEY.to_string());
        if root.contains_key(&key) {
            return Ok(None);
        }
        let file: SettingsFile =
            serde_yaml::from_value(serde_yaml::Value::Mapping(root.clone()))
                .map_err(|error| format!("Failed to parse settings file: {error}"))?;
        let conversion = convert_settings_tiers(&file, enabled);
        conversion.models.validate().map_err(|error| {
            format!("the tier grid converts to models that do not validate: {error}")
        })?;
        let value = serde_yaml::to_value(&conversion.models)
            .map_err(|error| format!("Failed to serialize models: {error}"))?;
        root.insert(key, value);
        Ok(Some(conversion.notes))
    })
}

pub fn retire_tier_keys(config_dir: &std::path::Path) -> Result<bool, String> {
    mutate_workspace_settings(config_dir, "cairn: retire the tier grid", |root| {
        if !TIER_GRID_KEYS.iter().any(|key| root.contains_key(*key)) {
            return Ok(false);
        }
        if !root.contains_key(MODELS_KEY) {
            return Err(
                "the tier grid cannot be removed before it is converted to `models`".to_string(),
            );
        }
        retire_grid_in(config_dir, root)
    })
}

const RETIRED_RUNG_KEYS: &[&str] = &["effort", "effortLevel"];

pub fn retire_rung_efforts(config_dir: &std::path::Path) -> Result<bool, String> {
    mutate_workspace_settings(
        config_dir,
        "cairn: remove per-model efforts from the ladder",
        |root| {
            let Some(serde_yaml::Value::Mapping(models)) = root.get_mut(MODELS_KEY) else {
                return Ok(false);
            };
            let Some(serde_yaml::Value::Sequence(ladder)) = models.get_mut("ladder") else {
                return Ok(false);
            };
            let mut removed = false;
            for rung in ladder.iter_mut() {
                if let serde_yaml::Value::Mapping(rung) = rung {
                    for key in RETIRED_RUNG_KEYS {
                        removed |= rung.remove(*key).is_some();
                    }
                }
            }
            Ok(removed)
        },
    )
}

pub const RETIRED_LEVELS_FILE: &str = "models-levels.retired.yaml";

pub fn retire_ladder_levels(config_dir: &std::path::Path) -> Result<bool, String> {
    mutate_workspace_settings(
        config_dir,
        "cairn: model bands replace ladder levels",
        |root| {
            let Some(models) = root.get(MODELS_KEY).cloned() else {
                return Ok(false);
            };
            let raw = serde_json::to_value(&models)
                .map_err(|error| format!("Failed to read models: {error}"))?;
            if !crate::allotment::holds_retired_levels(&raw) {
                return Ok(false);
            }
            let converted: ModelsConfig = serde_yaml::from_value(models.clone())
                .map_err(|error| format!("Failed to parse models: {error}"))?;
            archive_retired_levels(config_dir, &models)?;
            let value = serde_yaml::to_value(&converted)
                .map_err(|error| format!("Failed to serialize models: {error}"))?;
            root.insert(serde_yaml::Value::String(MODELS_KEY.to_string()), value);
            Ok(true)
        },
    )
}

pub fn archived_band_mins(config_dir: &std::path::Path) -> Vec<(String, f64)> {
    let mins = |text: &str| -> Vec<(String, f64)> {
        let Ok(root) = serde_yaml::from_str::<serde_yaml::Value>(text) else {
            return Vec::new();
        };
        root.get(MODELS_KEY)
            .and_then(|models| models.get("pools"))
            .and_then(serde_yaml::Value::as_sequence)
            .into_iter()
            .flatten()
            .filter_map(|pool| {
                let id = pool.get("id")?.as_str()?.to_string();
                let min = pool.get("band")?.get("min")?.as_f64()?;
                Some((id, min))
            })
            .collect()
    };
    [
        config_dir.join(RETIRED_LEVELS_FILE),
        get_settings_path(config_dir),
    ]
    .iter()
    .filter_map(|path| std::fs::read_to_string(path).ok())
    .map(|text| mins(&text))
    .find(|found| !found.is_empty())
    .unwrap_or_default()
}

fn archive_retired_levels(
    config_dir: &std::path::Path,
    models: &serde_yaml::Value,
) -> Result<(), String> {
    let path = config_dir.join(RETIRED_LEVELS_FILE);
    if path.exists() {
        return Ok(());
    }
    let mut root = serde_yaml::Mapping::new();
    root.insert(MODELS_KEY.into(), models.clone());
    let yaml = serde_yaml::to_string(&root)
        .map_err(|error| format!("Failed to serialize the retired ladder levels: {error}"))?;
    std::fs::write(
        &path,
        format!(
            "# This workspace's models as they were when ladder levels became band membership.\n\
             # A backup only; models live in settings.yaml.\n\
             {yaml}"
        ),
    )
    .map_err(|error| format!("Failed to write {}: {error}", path.display()))
}

pub const RETIRED_GRID_FILE: &str = "tier-grid.retired.yaml";

fn archive_retired_grid(config_dir: &std::path::Path, grid: &LegacyGrid) -> Result<(), String> {
    let path = config_dir.join(RETIRED_GRID_FILE);
    if path.exists() {
        return Ok(());
    }
    let yaml = serde_yaml::to_string(grid)
        .map_err(|error| format!("Failed to serialize the retired tier grid: {error}"))?;
    std::fs::write(
        &path,
        format!(
            "# The tier grid this workspace had when it moved to model pools.\n\
             # Read only to convert a project's leftover tier overrides; models live in settings.yaml.\n\
             {yaml}"
        ),
    )
    .map_err(|error| format!("Failed to write {}: {error}", path.display()))
}

pub fn workspace_legacy_grid(config_dir: &std::path::Path) -> Result<LegacyGrid, String> {
    let file = load_settings_file(config_dir)?;
    if file.has_tier_grid() {
        return Ok(file.legacy_grid());
    }
    let path = config_dir.join(RETIRED_GRID_FILE);
    match std::fs::read_to_string(&path) {
        Ok(text) => serde_yaml::from_str(&text)
            .map_err(|error| format!("Failed to parse {}: {error}", path.display())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(file.legacy_grid()),
        Err(error) => Err(format!("Failed to read {}: {error}", path.display())),
    }
}

pub(super) fn retire_grid_in(
    config_dir: &std::path::Path,
    root: &mut serde_yaml::Mapping,
) -> Result<bool, String> {
    if !root.contains_key(MODELS_KEY) || !TIER_GRID_KEYS.iter().any(|key| root.contains_key(*key)) {
        return Ok(false);
    }
    let file: SettingsFile = serde_yaml::from_value(serde_yaml::Value::Mapping(root.clone()))
        .map_err(|error| format!("Failed to parse settings file: {error}"))?;
    archive_retired_grid(config_dir, &file.legacy_grid())?;
    if let (Some(raw), Some(models)) = (non_blank(&file.decision_model), &file.models) {
        let grid = file.legacy_grid();
        let converted = convert_decision_model(&raw, &grid.as_tiers(), &models.pools);
        if converted != raw {
            root.insert(
                serde_yaml::Value::String("decisionModel".to_string()),
                serde_yaml::Value::String(converted),
            );
        }
    }
    for key in TIER_GRID_KEYS {
        root.remove(*key);
    }
    Ok(true)
}
