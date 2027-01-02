mod build_services;
mod fleet;
mod judgment;
mod migration;
mod providers;
mod schema;
mod sections;
mod update;
mod workspace;

#[cfg(test)]
mod enabled_provider_tests;
#[cfg(test)]
mod fleet_settings_tests;
#[cfg(test)]
mod owned_drain_tests;
#[cfg(test)]
mod tests;

pub use build_services::{
    build_service_templates, colocated_cell_inventory, delete_build_service, load_build_services,
    load_build_services_checked, mutate_build_services, read_build_service_templates_strict,
    set_build_service_enabled, upsert_build_service,
};
pub use fleet::{
    load_fleet, load_fleet_authoritative, migrate_desktop_automation, mutate_fleet,
    mutate_fleet_committed, read_fleet_strict, set_fleet, set_host_memory_groups,
};
pub use judgment::{
    load_judgment_settings, CheckInRiskSettings, CheckInScoringMode, JudgmentSettings,
    ScoreAggregation,
};
pub use migration::{
    archived_band_mins, convert_settings_tiers, migrate_legacy_agy_billing, migrate_models,
    retire_ladder_levels, retire_rung_efforts, retire_tier_keys, workspace_legacy_grid,
    LegacyAgyBilling, RETIRED_GRID_FILE, RETIRED_LEVELS_FILE,
};
pub use providers::{migrate_enabled_providers, retire_built_in_providers, ProviderNames};
pub use schema::{
    clamp_compact_threshold, clamp_seed_budget_tokens, clamp_seed_eras, LegacyGrid, SearchSettings,
    SettingsFile, DEFAULT_MAX_CONCURRENT_EXECUTIONS, DEFAULT_SEED_BUDGET_TOKENS, DEFAULT_SEED_ERAS,
    DEFAULT_THREAD_COMPACT_THRESHOLD,
};
pub use sections::{
    load_accepted_fence_commands, load_archive_settings, load_browser_network_sensitive_names,
    load_event_log_settings, load_inference, load_mcp_public_url, load_sandbox_deny_read,
    load_served_api, load_unfenced_executors, load_voice_preferences,
    load_zero_data_retention_providers, mutate_unfenced_executors, read_archive_strict,
    set_accepted_fence_command, set_inference, set_served_api, set_voice_preferences,
    ArchiveSettings, EventLogSettings, McpEndpointSettings, UnfencedExecutor, DEFAULT_DB_BUDGET_GB,
    DEFAULT_HOT_WINDOW_DAYS,
};
pub use update::{
    commit_managed_embedding, embedding_intent_revision, preview_settings_update,
    reconcile_settings_update, update_settings, SettingsReconciliation,
};
pub use workspace::{
    check_settings_revision, get_settings_path, load_settings, load_settings_file,
    load_settings_file_with_revision, load_settings_snapshot, mutate_workspace_settings,
    mutate_workspace_settings_committed, save_settings, settings_file_stamp, settings_revision,
    with_settings_revision, CommitOutcome,
};

pub use cairn_platform::logging::{load_log_level, load_log_retention_days};
