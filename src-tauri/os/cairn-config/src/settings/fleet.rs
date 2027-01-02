use std::sync::{Mutex, OnceLock};

use super::schema::parse_fleet_block;
use super::workspace::{
    load_settings_file, mutate_workspace_settings, mutate_workspace_settings_with_sync,
    sync_settings_directory, CommitOutcome,
};

pub fn load_fleet(config_dir: &std::path::Path) -> crate::fleet::FleetConfig {
    load_settings_file(config_dir)
        .ok()
        .and_then(|file| file.fleet().ok().flatten())
        .unwrap_or_default()
        .healed()
}

pub fn read_fleet_strict(
    config_dir: &std::path::Path,
) -> Result<crate::fleet::FleetConfig, String> {
    Ok(load_settings_file(config_dir)?
        .fleet()?
        .unwrap_or_default()
        .healed())
}

static FLEET_MUTATION_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

fn fleet_mutation_guard() -> std::sync::MutexGuard<'static, ()> {
    FLEET_MUTATION_LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

const BUILD_SLOTS_KEY: &str = "buildSlots";

fn insert_fleet(
    root: &mut serde_yaml::Mapping,
    config: &crate::fleet::FleetConfig,
) -> Result<(), String> {
    config.validate()?;
    root.insert(
        serde_yaml::Value::String(BUILD_SLOTS_KEY.to_string()),
        serde_yaml::to_value(config)
            .map_err(|error| format!("Failed to serialize build slots: {error}"))?,
    );
    Ok(())
}

pub fn set_fleet(
    config_dir: &std::path::Path,
    config: &crate::fleet::FleetConfig,
) -> Result<(), String> {
    let _fleet = fleet_mutation_guard();
    mutate_workspace_settings(config_dir, "cairn: update settings", |root| {
        let held_roles = root
            .get(BUILD_SLOTS_KEY)
            .and_then(|slots| slots.get("machineRoles"))
            .and_then(|roles| serde_yaml::from_value(roles.clone()).ok())
            .unwrap_or_default();
        let held_build_root = root
            .get(BUILD_SLOTS_KEY)
            .and_then(|slots| slots.get("colocatedBuildRoot"))
            .and_then(|build_root| serde_yaml::from_value(build_root.clone()).ok());
        let held = match root.get(BUILD_SLOTS_KEY) {
            None => crate::fleet::FleetConfig::default(),
            Some(slots) => parse_fleet_block(slots)?.healed(),
        };
        let mut next = config.clone();
        next.carry_machine_roles(held_roles);
        next.carry_publish_kinds(held.publish_kinds);
        next.colocated_build_root = held_build_root;
        next.host_memory_groups = held.host_memory_groups;
        next.inference_host_bindings = held.inference_host_bindings;
        next.machine_services = held.machine_services;
        next.weight_roots = held.weight_roots;
        next.drains = held.drains;
        insert_fleet(root, &next)
    })
}

pub fn set_host_memory_groups(
    config_dir: &std::path::Path,
    groups: std::collections::BTreeMap<String, crate::fleet::HostMemoryGroup>,
    publish: impl FnOnce(&crate::fleet::FleetConfig),
) -> Result<(), String> {
    mutate_fleet(
        config_dir,
        |config| {
            config.host_memory_groups = groups;
            config.validate_host_memory_groups()
        },
        publish,
    )
}

pub fn mutate_fleet<T>(
    config_dir: &std::path::Path,
    mutate: impl FnOnce(&mut crate::fleet::FleetConfig) -> Result<T, String>,
    publish: impl FnOnce(&crate::fleet::FleetConfig),
) -> Result<T, String> {
    let outcome = mutate_fleet_committed(config_dir, mutate, publish)?;
    if let Some(warning) = outcome.durability_warning {
        log::error!("Committed fleet settings require durability reconciliation: {warning}");
    }
    Ok(outcome.value)
}

pub fn mutate_fleet_committed<T>(
    config_dir: &std::path::Path,
    mutate: impl FnOnce(&mut crate::fleet::FleetConfig) -> Result<T, String>,
    publish: impl FnOnce(&crate::fleet::FleetConfig),
) -> Result<CommitOutcome<T>, String> {
    mutate_fleet_with_sync(config_dir, mutate, publish, sync_settings_directory)
}

pub(super) fn mutate_fleet_with_sync<T>(
    config_dir: &std::path::Path,
    mutate: impl FnOnce(&mut crate::fleet::FleetConfig) -> Result<T, String>,
    publish: impl FnOnce(&crate::fleet::FleetConfig),
    sync_directory: fn(&std::path::Path) -> Result<(), String>,
) -> Result<CommitOutcome<T>, String> {
    let _fleet = fleet_mutation_guard();
    let outcome = mutate_workspace_settings_with_sync(
        config_dir,
        "cairn: update settings",
        |root| {
            let mut config = match root.get(BUILD_SLOTS_KEY) {
                None => crate::fleet::FleetConfig::default(),
                Some(slots) => parse_fleet_block(slots)?.healed(),
            };
            config.validate()?;
            let result = mutate(&mut config)?;
            insert_fleet(root, &config)?;
            Ok((result, config))
        },
        sync_directory,
    )?;
    let (result, config) = outcome.value;
    // WHY: publish runs under the fleet lock, so it must not await, do I/O, or
    // re-enter settings.
    publish(&config);
    Ok(CommitOutcome {
        value: result,
        durability_warning: outcome.durability_warning,
    })
}

pub fn load_fleet_authoritative(
    config_dir: &std::path::Path,
    publish: impl FnOnce(&crate::fleet::FleetConfig),
) -> Result<CommitOutcome<crate::fleet::FleetConfig>, String> {
    mutate_fleet_committed(config_dir, |config| Ok(config.clone()), publish)
}

pub fn migrate_desktop_automation(
    config_dir: &std::path::Path,
) -> Result<Option<Vec<String>>, String> {
    let _fleet = fleet_mutation_guard();
    mutate_workspace_settings(
        config_dir,
        "cairn: convert desktop automation to machine services",
        |root| {
            let Some(slots) = root.get(BUILD_SLOTS_KEY) else {
                return Ok(None);
            };
            let mut config = parse_fleet_block(slots)?;
            let Some(notes) = config.adopt_legacy_desktop_automation() else {
                return Ok(None);
            };
            insert_fleet(root, &config.healed())?;
            Ok(Some(notes))
        },
    )
}
