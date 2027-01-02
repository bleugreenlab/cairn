use std::collections::HashMap;
use std::path::PathBuf;

use super::fleet::{load_fleet, read_fleet_strict};
use super::workspace::{load_settings_file, mutate_workspace_settings};

pub fn load_build_services(
    config_dir: &std::path::Path,
) -> HashMap<String, crate::build_services::BuildServiceConfig> {
    load_settings_file(config_dir)
        .ok()
        .and_then(|file| file.build_services)
        .unwrap_or_default()
}

pub fn load_build_services_checked(
    config_dir: &std::path::Path,
) -> Result<HashMap<String, crate::build_services::BuildServiceConfig>, String> {
    load_settings_file(config_dir)
        .map(|file| file.build_services.unwrap_or_default())
        .map_err(|_| "Cannot read build service settings".into())
}

pub fn set_build_service_enabled(
    config_dir: &std::path::Path,
    name: &str,
    enabled: bool,
) -> Result<(), String> {
    mutate_build_services(config_dir, |map| {
        let config = map
            .get_mut(name)
            .ok_or_else(|| format!("unknown build service: {name}"))?;
        config.enabled = enabled;
        Ok(())
    })
}

pub fn upsert_build_service(
    config_dir: &std::path::Path,
    name: &str,
    config: &crate::build_services::BuildServiceConfig,
) -> Result<(), String> {
    mutate_build_services(config_dir, |map| {
        map.insert(name.to_string(), config.clone());
        Ok(())
    })
}

pub fn delete_build_service(config_dir: &std::path::Path, name: &str) -> Result<(), String> {
    mutate_build_services(config_dir, |map| {
        map.remove(name);
        Ok(())
    })
}

pub fn mutate_build_services<T>(
    config_dir: &std::path::Path,
    mutate: impl FnOnce(
        &mut HashMap<String, crate::build_services::BuildServiceConfig>,
    ) -> Result<T, String>,
) -> Result<T, String> {
    mutate_workspace_settings(config_dir, "cairn: update settings", |root| {
        let key = serde_yaml::Value::String("buildServices".to_string());
        let mut map = match root.get(&key).cloned() {
            Some(value) if !value.is_null() => serde_yaml::from_value(value)
                .map_err(|error| format!("Failed to parse build services: {error}"))?,
            None | Some(_) => HashMap::new(),
        };
        let before = map.clone();
        let result = mutate(&mut map)?;
        if before == map {
            return Ok(result);
        }
        root.insert(
            key,
            serde_yaml::to_value(map)
                .map_err(|error| format!("Failed to serialize build services: {error}"))?,
        );
        Ok(result)
    })
}

pub fn colocated_cell_inventory(config_dir: &std::path::Path) -> PathBuf {
    load_fleet(config_dir)
        .colocated_build_root
        .map_or_else(|| config_dir.to_path_buf(), |root| root.path)
        .join(cairn_common::runtime::BUILD_SLOTS_DIR)
}

pub fn build_service_templates(
    config_dir: &std::path::Path,
    worktree: Option<std::path::PathBuf>,
) -> crate::build_services::Templates {
    build_service_templates_from(
        config_dir,
        worktree,
        Some(PathBuf::from("/")),
        load_fleet(config_dir),
    )
    .expect("the default account home is available")
}

pub fn read_build_service_templates_strict(
    config_dir: &std::path::Path,
) -> Result<crate::build_services::Templates, String> {
    build_service_templates_from(config_dir, None, None, read_fleet_strict(config_dir)?)
}

fn build_service_templates_from(
    config_dir: &std::path::Path,
    worktree: Option<PathBuf>,
    fallback_home: Option<PathBuf>,
    fleet: crate::fleet::FleetConfig,
) -> Result<crate::build_services::Templates, String> {
    const NO_ACCOUNT_HOME: &str = "Could not locate the account home directory";
    let home = dirs::home_dir().or(fallback_home).ok_or(NO_ACCOUNT_HOME)?;
    let worktrees = home.join(".cairn").join("worktrees");
    let build_root = fleet.colocated_build_root;
    Ok(crate::build_services::Templates {
        cache_home: build_root
            .as_ref()
            .map_or_else(|| home.clone(), |root| root.cache_home()),
        build_root: build_root.map_or_else(|| config_dir.to_path_buf(), |root| root.path),
        home,
        cairn_home: config_dir.to_path_buf(),
        worktrees,
        worktree,
    })
}
