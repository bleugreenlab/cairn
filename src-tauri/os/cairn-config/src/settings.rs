use parking_lot::ReentrantMutex;
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::HashMap;
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

use cairn_common::logging::LogLevel;

use crate::allotment::{
    convert_decision_model, convert_tiers, Conversion, LegacyTiers, ModelsConfig,
};
use crate::legacy_presets::{
    default_claude_presets, default_grid, tier_defaults_from_single_backend, LEGACY_TIERS,
};
use crate::models::{
    ChannelsConfig, ExternalReplyMode, MergeType, Model, OpenRouterRouting, Preset, Settings,
    ThinkingDisplayMode, TranscriptDensity, TranscriptTextSize, UpdateSettings,
};

pub const DEFAULT_THREAD_COMPACT_THRESHOLD: f64 = 0.8;
pub const DEFAULT_SEED_BUDGET_TOKENS: i32 = 12_000;
pub const DEFAULT_MAX_CONCURRENT_EXECUTIONS: i32 = 6;
pub const DEFAULT_SEED_ERAS: i32 = 3;
const DEFAULT_MAX_THINKING_TOKENS: i32 = 31999;

pub fn clamp_seed_budget_tokens(value: i32) -> i32 {
    value.max(1)
}

pub fn clamp_seed_eras(value: i32) -> i32 {
    value.max(0)
}

pub fn clamp_compact_threshold(value: f64) -> f64 {
    if !value.is_finite() {
        return DEFAULT_THREAD_COMPACT_THRESHOLD;
    }

    value.clamp(0.1, 1.0)
}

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

pub use cairn_platform::logging::load_log_retention_days;

fn deserialize_max_thinking_tokens<'de, D>(deserializer: D) -> Result<Option<Option<i32>>, D::Error>
where
    D: Deserializer<'de>,
{
    let value: Option<i32> = Option::deserialize(deserializer)?;
    Ok(Some(value))
}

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

fn parse_fleet_block(slots: &serde_yaml::Value) -> Result<crate::fleet::FleetConfig, String> {
    let mut slots = slots.clone();
    let mapping = slots
        .as_mapping_mut()
        .ok_or("buildSlots must be a mapping")?;
    if let Some(legacy) = mapping.remove(serde_yaml::Value::String("drainedMachines".into())) {
        if mapping.contains_key("drains") {
            return Err("buildSlots contains conflicting legacy and owned drain state".into());
        }
        let keys: Vec<String> = serde_yaml::from_value(legacy)
            .map_err(|error| format!("Invalid legacy drainedMachines: {error}"))?;
        let drains = crate::drain::DrainState::import_legacy(keys)?;
        mapping.insert(
            serde_yaml::Value::String("drains".into()),
            serde_yaml::to_value(drains).map_err(|error| error.to_string())?,
        );
    }
    // WHY: legacy values such as the SSH argument `-4` are YAML integers that
    // only a text round trip coerces into the strings the fleet schema holds.
    let yaml = serde_yaml::to_string(&slots)
        .map_err(|error| format!("Failed to serialize buildSlots: {error}"))?;
    let config: crate::fleet::FleetConfig = serde_yaml::from_str(&yaml)
        .map_err(|error| format!("Failed to parse buildSlots: {error}"))?;
    config.drains.validate()?;
    config.validate_host_memory_groups()?;
    Ok(config)
}

// WHY: serde's Option reads an explicit null as absent, and an absent block is
// the empty fleet, which a strict read must never infer from an undecodable one.
fn deserialize_raw_build_slots<'de, D>(
    deserializer: D,
) -> Result<Option<serde_yaml::Value>, D::Error>
where
    D: Deserializer<'de>,
{
    serde_yaml::Value::deserialize(deserializer).map(Some)
}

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

// WHY: a durability_warning arrives after the replacement committed, so it is
// never grounds to reapply a drain clear; reconcile the persisted receipt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitOutcome<T> {
    pub value: T,
    pub durability_warning: Option<String>,
}

pub fn mutate_fleet_committed<T>(
    config_dir: &std::path::Path,
    mutate: impl FnOnce(&mut crate::fleet::FleetConfig) -> Result<T, String>,
    publish: impl FnOnce(&crate::fleet::FleetConfig),
) -> Result<CommitOutcome<T>, String> {
    mutate_fleet_with_sync(config_dir, mutate, publish, sync_settings_directory)
}

fn mutate_fleet_with_sync<T>(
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

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchSettings {
    pub web_when_thin: Option<bool>,
}

impl SearchSettings {
    pub fn allows_web(self) -> bool {
        self.web_when_thin.unwrap_or(true)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SettingsFile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search: Option<SearchSettings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub voice: Option<crate::voice::VoicePreferences>,
    #[serde(default, skip_serializing)]
    tier_defaults: Option<HashMap<String, String>>,
    #[serde(default, skip_serializing)]
    tiers: Option<Vec<String>>,
    #[serde(default, skip_serializing)]
    backends: Option<HashMap<String, HashMap<String, Preset>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    models: Option<ModelsConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    enabled_providers: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    decision_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    image_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    speech_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    embedding_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    embedding_intent_revision: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_servers: Option<HashMap<String, cairn_packs::server_config::McpServerConfig>>,

    #[serde(default, skip_serializing)]
    active_backend: Option<String>,

    #[serde(default, skip_serializing)]
    default_model: Option<Model>,
    #[serde(default, skip_serializing)]
    preferred_models: Option<Vec<Model>>,

    #[serde(default, deserialize_with = "deserialize_max_thinking_tokens")]
    max_thinking_tokens: Option<Option<i32>>,
    #[serde(default)]
    merge_type: Option<MergeType>,
    #[serde(default, skip_serializing)]
    #[allow(dead_code)]
    auto_start_jobs: Option<bool>,
    #[serde(default)]
    orphan_cleanup_days: Option<i32>,
    #[serde(default)]
    repo_target_sweep_days: Option<i32>,
    #[serde(default)]
    bug_reports: Option<bool>,
    #[serde(default)]
    thinking_display_mode: Option<ThinkingDisplayMode>,
    #[serde(default)]
    transcript_text_size: Option<TranscriptTextSize>,
    #[serde(default)]
    transcript_density: Option<TranscriptDensity>,
    #[serde(default)]
    log_level: Option<LogLevel>,
    #[serde(default)]
    log_retention_days: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    updates: Option<cairn_common::update_channel::UpdatesSettings>,
    #[serde(default)]
    max_concurrent_executions: Option<i32>,
    #[serde(default)]
    max_paced_executions: Option<i32>,
    #[serde(default)]
    thread_compact_threshold: Option<f64>,
    #[serde(default)]
    seed_budget_tokens: Option<i32>,
    #[serde(default)]
    seed_eras: Option<i32>,
    #[serde(default)]
    external_replies: Option<ExternalReplyMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sandbox_deny_read: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mcp: Option<McpEndpointSettings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    browser_network_sensitive_names: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    build_services: Option<HashMap<String, crate::build_services::BuildServiceConfig>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(
        rename = "buildSlots",
        deserialize_with = "deserialize_raw_build_slots"
    )]
    build_slots: Option<serde_yaml::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inference: Option<crate::inference::InferenceSettings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub served_api: Option<crate::served_api::ServedApiSettings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub web_fetch: Option<HashMap<String, HashMap<String, serde_yaml::Value>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_web_fetch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub web_search: Option<HashMap<String, HashMap<String, serde_yaml::Value>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_web_search: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pdf: Option<HashMap<String, HashMap<String, serde_yaml::Value>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_pdf: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    openrouter_routing: Option<OpenRouterRouting>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    agy_subscription_tier: Option<crate::models::AgySubscriptionTier>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    agy_plan_choice: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    legacy_agy_billing: Option<LegacyAgyBilling>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zero_data_retention_providers: Option<Vec<String>>,
    #[serde(
        default,
        rename = "routeCallsViaOpenRouter",
        skip_serializing_if = "Option::is_none"
    )]
    route_calls_via_openrouter: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    private_dedicated_process_capacity: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    channels: Option<ChannelsConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    accepted_fence_commands: Option<HashMap<String, Vec<String>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unfenced_executors: Option<Vec<UnfencedExecutor>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    event_log: Option<EventLogSettings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    archive: Option<ArchiveSettings>,
    // WHY: kept opaque so an invalid storage block cannot take unrelated
    // security settings down with it; the storage loader validates it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    storage: Option<serde_yaml::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    judgment: Option<JudgmentSettings>,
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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CheckInScoringMode {
    #[default]
    FlaggedFilesOnly,
    AllEditedAndFlagged,
}

impl CheckInScoringMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FlaggedFilesOnly => "flagged-files-only",
            Self::AllEditedAndFlagged => "all-edited-and-flagged",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ScoreAggregation {
    #[default]
    Max,
    NoisyOr,
}

fn default_true() -> bool {
    true
}

fn default_check_in_answerer_model() -> Option<String> {
    Some("openrouter/liquid/d1.3-ultra".to_string())
}

fn default_small_pr_fallback_max_files() -> Option<usize> {
    Some(4)
}

fn default_max_untouched_reverse_importers() -> usize {
    12
}

fn default_calibrator_version() -> String {
    "uncalibrated".to_string()
}

fn default_per_unit_timeout_ms() -> u64 {
    60_000
}

fn default_eval_timeout_ms() -> u64 {
    120_000
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct CheckInRiskSettings {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_check_in_answerer_model")]
    pub answerer_model: Option<String>,
    #[serde(default)]
    pub scoring_mode: CheckInScoringMode,
    #[serde(default = "default_small_pr_fallback_max_files")]
    pub small_pr_fallback_max_files: Option<usize>,
    #[serde(default)]
    pub aggregation: ScoreAggregation,
    #[serde(default = "default_max_untouched_reverse_importers")]
    pub max_untouched_reverse_importers: usize,
    #[serde(default = "default_calibrator_version")]
    pub calibrator_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub calibrator_spec_path: Option<String>,
    #[serde(default = "default_per_unit_timeout_ms")]
    pub per_unit_timeout_ms: u64,
    #[serde(default = "default_eval_timeout_ms")]
    pub eval_timeout_ms: u64,
}

impl Default for CheckInRiskSettings {
    fn default() -> Self {
        Self {
            enabled: default_true(),
            answerer_model: default_check_in_answerer_model(),
            scoring_mode: CheckInScoringMode::default(),
            small_pr_fallback_max_files: default_small_pr_fallback_max_files(),
            aggregation: ScoreAggregation::default(),
            max_untouched_reverse_importers: default_max_untouched_reverse_importers(),
            calibrator_version: default_calibrator_version(),
            calibrator_spec_path: None,
            per_unit_timeout_ms: default_per_unit_timeout_ms(),
            eval_timeout_ms: default_eval_timeout_ms(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct JudgmentSettings {
    #[serde(default)]
    pub check_in_risk: CheckInRiskSettings,
}

pub fn load_judgment_settings(config_dir: &std::path::Path) -> JudgmentSettings {
    load_settings_file(config_dir)
        .ok()
        .and_then(|file| file.judgment)
        .unwrap_or_default()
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

fn adopt_legacy_default_thread(mut channels: ChannelsConfig) -> ChannelsConfig {
    if let Some(legacy) = channels.legacy_default_thread.take() {
        if channels.default_project.is_none() {
            channels.default_project = legacy_default_thread_project(&legacy);
        }
    }
    channels
}

fn legacy_default_thread_project(uri: &str) -> Option<String> {
    uri.trim()
        .strip_prefix("cairn://p/")?
        .split(['/', '?', '#'])
        .next()
        .filter(|project| !project.is_empty())
        .map(cairn_uri::canonical_project)
}

fn migrate_legacy_models_to_presets(
    legacy_models: &[Model],
    claude_presets: &mut HashMap<String, Preset>,
    tiers: &[String],
) {
    let default_model_to_tier: HashMap<String, String> = {
        let defaults = default_claude_presets(Some(DEFAULT_MAX_THINKING_TOKENS));
        defaults
            .into_iter()
            .map(|(tier, preset)| (preset.model.as_str().to_string(), tier))
            .collect()
    };

    let mut assigned_tiers: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut unassigned_models: Vec<Model> = Vec::new();

    for legacy_model in legacy_models {
        if let Some(tier) = default_model_to_tier.get(legacy_model.as_str()) {
            if !assigned_tiers.contains(tier) {
                if let Some(preset) = claude_presets.get_mut(tier) {
                    preset.model = legacy_model.clone();
                    assigned_tiers.insert(tier.clone());
                    continue;
                }
            }
        }
        unassigned_models.push(legacy_model.clone());
    }

    let remaining_tiers: Vec<&String> = tiers
        .iter()
        .filter(|t| !assigned_tiers.contains(t.as_str()))
        .collect();

    for (model, tier) in unassigned_models.iter().zip(remaining_tiers.iter()) {
        if let Some(preset) = claude_presets.get_mut(tier.as_str()) {
            preset.model = model.clone();
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LegacyGrid {
    pub tiers: Vec<String>,
    pub tier_defaults: HashMap<String, String>,
    pub backends: HashMap<String, HashMap<String, Preset>>,
}

impl LegacyGrid {
    pub fn as_tiers(&self) -> LegacyTiers<'_> {
        LegacyTiers {
            tiers: &self.tiers,
            tier_defaults: &self.tier_defaults,
            backends: &self.backends,
        }
    }
}

impl SettingsFile {
    pub fn fleet(&self) -> Result<Option<crate::fleet::FleetConfig>, String> {
        self.build_slots.as_ref().map(parse_fleet_block).transpose()
    }

    pub fn has_tier_grid(&self) -> bool {
        self.tier_defaults.is_some()
            || self.tiers.is_some()
            || self.backends.is_some()
            || self.active_backend.is_some()
    }

    pub fn legacy_grid(&self) -> LegacyGrid {
        let max_thinking_tokens = match self.max_thinking_tokens {
            None => Some(DEFAULT_MAX_THINKING_TOKENS),
            Some(inner) => inner,
        };
        let mut backends = default_grid(max_thinking_tokens);
        let tiers: Vec<String> = match &self.backends {
            Some(on_disk) => {
                for (name, presets) in on_disk.clone() {
                    backends.insert(name, presets);
                }
                self.resolved_tiers()
            }
            None => {
                let tiers: Vec<String> = LEGACY_TIERS.iter().map(|s| s.to_string()).collect();
                let legacy_models = match (&self.preferred_models, &self.default_model) {
                    (Some(models), _) if !models.is_empty() => models.clone(),
                    (_, Some(model)) => vec![model.clone()],
                    _ => vec![],
                };
                if !legacy_models.is_empty() {
                    if let Some(claude_presets) = backends.get_mut("claude") {
                        migrate_legacy_models_to_presets(&legacy_models, claude_presets, &tiers);
                    }
                }
                tiers
            }
        };
        LegacyGrid {
            tier_defaults: self.resolved_tier_defaults(&tiers),
            tiers,
            backends,
        }
    }

    fn resolved_tier_defaults(&self, tiers: &[String]) -> HashMap<String, String> {
        if let Some(configured) = &self.tier_defaults {
            return tiers
                .iter()
                .filter_map(|tier| {
                    configured
                        .get(tier)
                        .map(|backend| (tier.clone(), backend.clone()))
                })
                .collect();
        }
        let legacy = self.active_backend.as_deref().unwrap_or("claude");
        tier_defaults_from_single_backend(legacy, tiers)
    }

    fn resolved_tiers(&self) -> Vec<String> {
        self.tiers
            .clone()
            .unwrap_or_else(|| LEGACY_TIERS.iter().map(|s| s.to_string()).collect())
    }

    fn depended_on_providers(&self, credentialed: &[String]) -> Vec<String> {
        let mut evidence: Vec<String> =
            if self.tier_defaults.is_some() || self.active_backend.is_some() {
                self.resolved_tier_defaults(&self.resolved_tiers())
                    .into_values()
                    .collect()
            } else {
                Vec::new()
            };
        evidence.extend(credentialed.iter().cloned());
        let routes_calls = self.route_calls_via_openrouter.unwrap_or(false)
            || self
                .openrouter_routing
                .as_ref()
                .is_some_and(|routing| *routing != OpenRouterRouting::default());
        if routes_calls {
            evidence.push("openrouter".to_string());
        }
        evidence.retain(|backend| cairn_models_types::catalog::is_supported(backend));
        cairn_models_types::catalog::in_catalog_order(evidence)
    }

    pub fn to_settings(&self) -> Settings {
        let max_thinking_tokens = match self.max_thinking_tokens {
            None => Some(DEFAULT_MAX_THINKING_TOKENS),
            Some(inner) => inner,
        };

        Settings {
            revision: String::new(),
            models: self.models.clone(),
            enabled_providers: match &self.enabled_providers {
                Some(enabled) => cairn_models_types::catalog::in_catalog_order(enabled),
                None => cairn_models_types::catalog::PROVIDER_CATALOG
                    .iter()
                    .filter(|entry| !entry.opt_in)
                    .map(|entry| entry.key.to_string())
                    .collect(),
            }
            .into_iter()
            .filter(|key| !cairn_models_types::catalog::is_built_in(key))
            .collect(),
            decision_model: non_blank(&self.decision_model),
            image_model: non_blank(&self.image_model),
            speech_model: non_blank(&self.speech_model),
            embedding_model: non_blank(&self.embedding_model),
            system_prompt: String::new(),
            max_thinking_tokens,
            merge_type: self.merge_type.clone().unwrap_or(MergeType::Squash),
            auto_start_jobs: true,
            orphan_cleanup_days: self.orphan_cleanup_days.unwrap_or(3),
            repo_target_sweep_days: self.repo_target_sweep_days.unwrap_or(0).max(0),
            bug_reports: self.bug_reports.unwrap_or(true),
            thinking_display_mode: self
                .thinking_display_mode
                .clone()
                .unwrap_or(ThinkingDisplayMode::Full),
            transcript_text_size: self.transcript_text_size.unwrap_or_default(),
            transcript_density: self.transcript_density.unwrap_or_default(),
            max_concurrent_executions: self
                .max_concurrent_executions
                .unwrap_or(DEFAULT_MAX_CONCURRENT_EXECUTIONS)
                .max(1),
            max_paced_executions: self
                .max_paced_executions
                .unwrap_or(cairn_domain::DEFAULT_MAX_PACED_EXECUTIONS)
                .max(0),
            thread_compact_threshold: clamp_compact_threshold(
                self.thread_compact_threshold
                    .unwrap_or(DEFAULT_THREAD_COMPACT_THRESHOLD),
            ),
            seed_budget_tokens: clamp_seed_budget_tokens(
                self.seed_budget_tokens
                    .unwrap_or(DEFAULT_SEED_BUDGET_TOKENS),
            ),
            seed_eras: clamp_seed_eras(self.seed_eras.unwrap_or(DEFAULT_SEED_ERAS)),
            external_replies: self
                .external_replies
                .clone()
                .unwrap_or(ExternalReplyMode::Watchers),
            log_level: self.log_level.unwrap_or(LogLevel::Standard),
            log_retention_days: self
                .log_retention_days
                .unwrap_or(cairn_common::logging::DEFAULT_LOG_RETENTION_DAYS)
                .max(1),
            updates: self.updates.unwrap_or_default(),
            openrouter_routing: self.openrouter_routing.clone().unwrap_or_default(),
            route_calls_via_openrouter: self.route_calls_via_openrouter.unwrap_or(false),
            private_dedicated_process_capacity: self
                .private_dedicated_process_capacity
                .filter(|ceiling| *ceiling > 0),
            channels: self
                .channels
                .clone()
                .map(adopt_legacy_default_thread)
                .unwrap_or_default(),
        }
    }

    pub fn from_settings(settings: &Settings) -> Self {
        Self {
            voice: None,
            tier_defaults: None,
            active_backend: None,
            tiers: None,
            backends: None,
            models: settings.models.clone(),
            enabled_providers: Some(settings.enabled_providers.clone()),
            decision_model: settings.decision_model.clone(),
            image_model: settings.image_model.clone(),
            speech_model: settings.speech_model.clone(),
            embedding_model: settings.embedding_model.clone(),
            embedding_intent_revision: None,
            mcp_servers: None,
            default_model: None,
            preferred_models: None,
            max_thinking_tokens: Some(settings.max_thinking_tokens),
            merge_type: Some(settings.merge_type.clone()),
            auto_start_jobs: None,
            orphan_cleanup_days: Some(settings.orphan_cleanup_days),
            repo_target_sweep_days: Some(settings.repo_target_sweep_days.max(0)),
            bug_reports: Some(settings.bug_reports),
            thinking_display_mode: Some(settings.thinking_display_mode.clone()),
            transcript_text_size: Some(settings.transcript_text_size),
            transcript_density: Some(settings.transcript_density),
            log_level: Some(settings.log_level),
            log_retention_days: Some(settings.log_retention_days.max(1)),
            updates: (settings.updates != Default::default()).then_some(settings.updates),
            max_concurrent_executions: Some(settings.max_concurrent_executions.max(1)),
            max_paced_executions: Some(settings.max_paced_executions.max(0)),
            thread_compact_threshold: Some(clamp_compact_threshold(
                settings.thread_compact_threshold,
            )),
            seed_budget_tokens: Some(clamp_seed_budget_tokens(settings.seed_budget_tokens)),
            seed_eras: Some(clamp_seed_eras(settings.seed_eras)),
            external_replies: Some(settings.external_replies.clone()),
            openrouter_routing: if settings.openrouter_routing == OpenRouterRouting::default() {
                None
            } else {
                Some(settings.openrouter_routing.clone())
            },
            route_calls_via_openrouter: settings.route_calls_via_openrouter.then_some(true),
            private_dedicated_process_capacity: settings.private_dedicated_process_capacity,
            channels: (settings.channels != ChannelsConfig::default())
                .then(|| settings.channels.clone()),
            agy_subscription_tier: None,
            agy_plan_choice: None,
            legacy_agy_billing: None,
            sandbox_deny_read: None,
            mcp: None,
            browser_network_sensitive_names: None,
            build_services: None,
            build_slots: None,
            inference: None,
            served_api: None,
            accepted_fence_commands: None,
            unfenced_executors: None,
            event_log: None,
            archive: None,
            storage: None,
            judgment: None,
            web_fetch: None,
            active_web_fetch: None,
            search: None,
            web_search: None,
            active_web_search: None,
            pdf: None,
            active_pdf: None,
            zero_data_retention_providers: None,
        }
    }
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

fn mutate_workspace_settings_with_sync<T>(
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
    super::commit_and_maybe_push(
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
fn sync_settings_directory(config_dir: &std::path::Path) -> Result<(), String> {
    std::fs::File::open(config_dir)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| {
            format!("settings replacement committed but directory sync failed: {error}")
        })
}

// WHY: std has no portable directory fsync, so only Unix syncs the parent.
#[cfg(not(unix))]
fn sync_settings_directory(_config_dir: &std::path::Path) -> Result<(), String> {
    Ok(())
}

pub use cairn_platform::logging::load_log_level;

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

pub fn load_accepted_fence_commands(config_dir: &std::path::Path) -> HashMap<String, Vec<String>> {
    load_settings_file(config_dir)
        .ok()
        .and_then(|f| f.accepted_fence_commands)
        .unwrap_or_default()
}

const UNFENCED_EXECUTORS_KEY: &str = "unfencedExecutors";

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

const SETTINGS_DTO_KEYS: &[&str] = &[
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

fn merge_settings_keys(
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

pub fn save_settings(config_dir: &std::path::Path, settings: &Settings) -> Result<(), String> {
    mutate_workspace_settings(config_dir, "cairn: update settings", |root| {
        merge_settings_keys(config_dir, root, settings)
    })
}

pub fn embedding_intent_revision(config_dir: &std::path::Path) -> Result<u64, String> {
    Ok(load_settings_file(config_dir)?
        .embedding_intent_revision
        .unwrap_or_default())
}

const EMBEDDING_INTENT_REVISION_KEY: &str = "embeddingIntentRevision";

pub fn commit_managed_embedding(
    config_dir: &std::path::Path,
    selection: &str,
    expected_revision: u64,
    complete_operation: impl FnOnce(&mut serde_yaml::Mapping) -> Result<bool, String>,
) -> Result<bool, String> {
    mutate_workspace_settings(config_dir, "cairn: activate managed embeddings", |root| {
        let file: SettingsFile =
            serde_yaml::from_value(serde_yaml::Value::Mapping(root.clone()))
                .map_err(|error| format!("Failed to parse settings file: {error}"))?;
        if file.embedding_intent_revision.unwrap_or_default() != expected_revision
            || file
                .embedding_model
                .is_some_and(|model| !model.trim().is_empty())
        {
            return Ok(false);
        }
        let mut candidate = root.clone();
        if !complete_operation(&mut candidate)? {
            return Ok(false);
        }
        let revision = expected_revision
            .checked_add(1)
            .ok_or("embedding intent revision exhausted")?;
        candidate.insert("embeddingModel".into(), selection.into());
        candidate.insert(EMBEDDING_INTENT_REVISION_KEY.into(), revision.into());
        *root = candidate;
        Ok(true)
    })
}

pub fn update_settings(
    config_dir: &std::path::Path,
    input: UpdateSettings,
    provider_names: &ProviderNames,
) -> Result<Settings, String> {
    mutate_workspace_settings(config_dir, "cairn: update settings", |root| {
        check_settings_revision(root, input.expected_revision.as_deref())?;
        let file: SettingsFile =
            serde_yaml::from_value(serde_yaml::Value::Mapping(root.clone()))
                .map_err(|error| format!("Failed to parse settings file: {error}"))?;
        let embedding_edit = input.embedding_model.is_some();
        let mut current = reconcile_settings_update(&file, input, provider_names)?.settings;
        merge_settings_keys(config_dir, root, &current)?;
        if embedding_edit {
            let revision = file
                .embedding_intent_revision
                .unwrap_or_default()
                .checked_add(1)
                .ok_or("embedding intent revision exhausted")?;
            root.insert(EMBEDDING_INTENT_REVISION_KEY.into(), revision.into());
        }
        current.revision = settings_revision(root)?;
        Ok(current)
    })
}

pub fn preview_settings_update(
    config_dir: &std::path::Path,
    input: UpdateSettings,
    provider_names: &ProviderNames,
) -> Result<Settings, String> {
    let file = load_settings_file(config_dir)?;
    Ok(reconcile_settings_update(&file, input, provider_names)?.settings)
}

pub struct SettingsReconciliation {
    pub settings: Settings,
    pub placed: Vec<String>,
    pub removed: Vec<String>,
}

pub fn reconcile_settings_update(
    file: &SettingsFile,
    input: UpdateSettings,
    provider_names: &ProviderNames,
) -> Result<SettingsReconciliation, String> {
    let mut current = file.to_settings();
    let enablement_changed = input.enabled_providers.is_some();
    let models_changed = input.models.is_some();
    let enabled_before = current.enabled_providers.clone();
    apply_settings_update(&mut current, input);
    validate_enabled_providers(&current, enablement_changed, provider_names)?;
    let (placed, removed) = reconcile_provider_models(&mut current, &enabled_before, file);
    if let (true, Some(models)) = (models_changed, &current.models) {
        models.validate()?;
    }
    Ok(SettingsReconciliation {
        settings: current,
        placed,
        removed,
    })
}

fn reconcile_provider_models(
    settings: &mut Settings,
    enabled_before: &[String],
    file: &SettingsFile,
) -> (Vec<String>, Vec<String>) {
    let mut placed = Vec::new();
    let mut removed = Vec::new();
    if let Some(models) = settings.models.as_mut() {
        for provider in enabled_before {
            if !settings.enabled_providers.contains(provider) {
                removed.extend(models.drop_provider(provider));
            }
        }
        let grid = file.legacy_grid();
        for provider in &settings.enabled_providers {
            if !enabled_before.contains(provider) {
                placed.extend(models.place_provider(&grid.as_tiers(), provider));
            }
        }
    }
    (placed, removed)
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

fn retire_grid_in(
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

pub fn migrate_enabled_providers(
    config_dir: &std::path::Path,
    credentialed: &[String],
) -> Result<Option<Vec<String>>, String> {
    mutate_workspace_settings(config_dir, "cairn: record installed providers", |root| {
        let key = serde_yaml::Value::String("enabledProviders".to_string());
        if root.contains_key(&key) {
            return Ok(None);
        }
        let file: SettingsFile =
            serde_yaml::from_value(serde_yaml::Value::Mapping(root.clone()))
                .map_err(|error| format!("Failed to parse settings file: {error}"))?;
        let enabled = file.depended_on_providers(credentialed);
        let value = serde_yaml::to_value(&enabled)
            .map_err(|error| format!("Failed to serialize installed providers: {error}"))?;
        root.insert(key, value);
        Ok(Some(enabled))
    })
}

pub fn retire_built_in_providers(config_dir: &std::path::Path) -> Result<Vec<String>, String> {
    mutate_workspace_settings(config_dir, "cairn: retire built-in providers", |root| {
        let key = serde_yaml::Value::String("enabledProviders".to_string());
        let Some(serde_yaml::Value::Sequence(enabled)) = root.get_mut(&key) else {
            return Ok(Vec::new());
        };
        let mut retired = Vec::new();
        enabled.retain(|entry| match entry.as_str() {
            Some(provider) if cairn_models_types::catalog::is_built_in(provider) => {
                retired.push(provider.to_string());
                false
            }
            _ => true,
        });
        Ok(retired)
    })
}

#[derive(Debug, Default, Clone)]
pub struct ProviderNames(std::collections::HashMap<String, String>);

impl ProviderNames {
    pub fn new(names: impl IntoIterator<Item = (String, String)>) -> Self {
        Self(names.into_iter().collect())
    }

    fn label(&self, key: &str) -> String {
        self.0
            .get(key)
            .cloned()
            .or_else(|| {
                cairn_models_types::catalog::descriptor(key)
                    .map(|entry| entry.display_name.to_string())
            })
            .unwrap_or_else(|| key.to_string())
    }
}

fn validate_enabled_providers(
    settings: &Settings,
    enablement_changed: bool,
    provider_names: &ProviderNames,
) -> Result<(), String> {
    use cairn_models_types::catalog;
    if enablement_changed && settings.enabled_providers.is_empty() {
        return Err(
            "A workspace needs at least one provider. Add a provider before removing this one."
                .to_string(),
        );
    }
    if let Some(unknown) = settings
        .enabled_providers
        .iter()
        .find(|key| !catalog::is_supported(key))
    {
        return Err(format!(
            "Unknown provider '{unknown}'. This version of Cairn ships: {}.",
            catalog::supported_keys().collect::<Vec<_>>().join(", ")
        ));
    }

    if enablement_changed {
        if let Some(built_in) = settings
            .enabled_providers
            .iter()
            .find(|key| catalog::is_built_in(key))
        {
            return Err(format!(
                "{} is built in: Cairn lists its models whenever it has something to serve, so a workspace never adds or removes it.",
                provider_names.label(built_in)
            ));
        }
    }

    let enabled = |key: &str| settings.enabled_providers.iter().any(|entry| entry == key);
    if settings.route_calls_via_openrouter && !enabled("openrouter") {
        return Err(
            "This workspace routes calls through OpenRouter. Turn that off in the same change, \
             or keep OpenRouter."
                .to_string(),
        );
    }

    Ok(())
}

fn non_blank(model: &Option<String>) -> Option<String> {
    model.clone().filter(|model| !model.trim().is_empty())
}

fn trimmed_model(value: Option<String>) -> Option<String> {
    value
        .map(|model| model.trim().to_string())
        .filter(|model| !model.is_empty())
}

fn apply_settings_update(current: &mut Settings, input: UpdateSettings) {
    if let Some(value) = input.models {
        current.models = Some(value);
    }
    if let Some(value) = input.enabled_providers {
        current.enabled_providers = cairn_models_types::catalog::in_catalog_order(value);
    }
    if let Some(value) = input.decision_model {
        current.decision_model = trimmed_model(value);
    }
    if let Some(value) = input.image_model {
        current.image_model = trimmed_model(value);
    }
    if let Some(value) = input.speech_model {
        current.speech_model = trimmed_model(value);
    }
    if let Some(value) = input.embedding_model {
        current.embedding_model = trimmed_model(value);
    }
    if let Some(value) = input.max_thinking_tokens {
        current.max_thinking_tokens = value;
    }
    if let Some(value) = input.merge_type {
        current.merge_type = value;
    }
    if let Some(value) = input.orphan_cleanup_days {
        current.orphan_cleanup_days = value.clamp(1, 30);
    }
    if let Some(value) = input.repo_target_sweep_days {
        current.repo_target_sweep_days = value.max(0);
    }
    if let Some(value) = input.bug_reports {
        current.bug_reports = value;
    }
    if let Some(value) = input.thinking_display_mode {
        current.thinking_display_mode = value;
    }
    if let Some(value) = input.transcript_text_size {
        current.transcript_text_size = value;
    }
    if let Some(value) = input.transcript_density {
        current.transcript_density = value;
    }
    if let Some(value) = input.max_concurrent_executions {
        current.max_concurrent_executions = value.max(1);
    }
    if let Some(value) = input.max_paced_executions {
        current.max_paced_executions = value.max(0);
    }
    if let Some(value) = input.thread_compact_threshold {
        current.thread_compact_threshold = clamp_compact_threshold(value);
    }
    if let Some(value) = input.seed_budget_tokens {
        current.seed_budget_tokens = clamp_seed_budget_tokens(value);
    }
    if let Some(value) = input.seed_eras {
        current.seed_eras = clamp_seed_eras(value);
    }
    if let Some(value) = input.external_replies {
        current.external_replies = value;
    }
    if let Some(value) = input.log_level {
        current.log_level = value;
    }
    if let Some(value) = input.log_retention_days {
        current.log_retention_days = value.max(1);
    }
    if let Some(value) = input.updates {
        current.updates = value;
    }
    if let Some(value) = input.openrouter_routing {
        current.openrouter_routing = value;
    }
    if let Some(value) = input.route_calls_via_openrouter {
        current.route_calls_via_openrouter = value;
    }
    if let Some(value) = input.private_dedicated_process_capacity {
        current.private_dedicated_process_capacity = (value > 0).then_some(value);
    }
    if let Some(mut value) = input.channels {
        // WHY: defaultProject and preferredTransport each have their own writer;
        // a whole-block settings snapshot could otherwise restore a stale value.
        value.default_project = current.channels.default_project.take();
        value.preferred_transport = current.channels.preferred_transport.take();
        value.legacy_default_thread = None;
        current.channels = value;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn test_settings() -> Settings {
        SettingsFile::default().to_settings()
    }

    #[test]
    fn settings_compare_and_set_refuses_second_writer_without_writing() {
        let temp = TempDir::new().unwrap();
        let dir = temp.path();
        let first = load_settings(dir);
        let second = load_settings(dir);
        assert!(!first.revision.is_empty());
        assert_eq!(first.revision, second.revision);
        let saved = update_settings(
            dir,
            UpdateSettings {
                expected_revision: Some(first.revision),
                orphan_cleanup_days: Some(12),
                ..Default::default()
            },
            &ProviderNames::default(),
        )
        .unwrap();
        assert_ne!(saved.revision, second.revision);
        assert_eq!(saved.revision, load_settings(dir).revision);
        let bytes = std::fs::read(get_settings_path(dir)).unwrap();
        update_settings(
            dir,
            UpdateSettings {
                expected_revision: Some(second.revision),
                orphan_cleanup_days: Some(24),
                ..Default::default()
            },
            &ProviderNames::default(),
        )
        .unwrap_err();
        assert_eq!(std::fs::read(get_settings_path(dir)).unwrap(), bytes);
        assert_eq!(load_settings(dir).orphan_cleanup_days, 12);
        let unguarded = update_settings(
            dir,
            UpdateSettings {
                orphan_cleanup_days: Some(24),
                ..Default::default()
            },
            &ProviderNames::default(),
        )
        .unwrap();
        assert_eq!(unguarded.orphan_cleanup_days, 24);
    }

    #[test]
    fn settings_revision_preserves_yaml_string_coercions() {
        let temp = TempDir::new().unwrap();
        std::fs::write(
            get_settings_path(temp.path()),
            "orphanCleanupDays: 12\nmcpServers:\n  test:\n    transport: stdio\n    command: echo\n    args: [123]\n",
        ).unwrap();
        let snapshot = load_settings_snapshot(temp.path()).unwrap();
        assert_eq!(snapshot.orphan_cleanup_days, 12);
    }

    #[test]
    fn settings_revision_covers_other_sections_and_survives_restart() {
        let temp = TempDir::new().unwrap();
        let dir = temp.path();
        let before = load_settings(dir).revision;
        mutate_workspace_settings(dir, "test section", |root| {
            root.insert(
                "unknownSection".into(),
                serde_yaml::from_str("{value: 1}").unwrap(),
            );
            Ok(())
        })
        .unwrap();
        let after = load_settings(dir).revision;
        assert_ne!(before, after);
        with_settings_revision(dir, Some(&after), || Ok(())).unwrap();
        assert!(with_settings_revision(dir, Some(&before), || Ok(())).is_err());
    }

    #[test]
    fn clearing_an_unset_embedding_model_advances_durable_intent() {
        let temp = TempDir::new().unwrap();
        let dir = temp.path();
        assert_eq!(embedding_intent_revision(dir).unwrap(), 0);
        for expected in 1..=2 {
            update_settings(
                dir,
                UpdateSettings {
                    embedding_model: Some(None),
                    ..Default::default()
                },
                &ProviderNames::default(),
            )
            .unwrap();
            assert_eq!(embedding_intent_revision(dir).unwrap(), expected);
            assert_eq!(load_settings(dir).embedding_model, None);
        }
        update_settings(dir, UpdateSettings::default(), &ProviderNames::default()).unwrap();
        assert_eq!(embedding_intent_revision(dir).unwrap(), 2);
    }

    #[test]
    fn seed_policy_defaults_and_clamps_on_read() {
        let file: SettingsFile =
            serde_yaml::from_str("seedBudgetTokens: 0\nseedEras: -2\n").unwrap();
        let settings = file.to_settings();
        assert_eq!(settings.seed_budget_tokens, 1);
        assert_eq!(settings.seed_eras, 0);
    }

    fn git_init(path: &std::path::Path) {
        assert!(crate::env::git()
            .args(["init", "-b", "main", "-q"])
            .current_dir(path)
            .status()
            .unwrap()
            .success());
    }

    fn git_bare(path: &std::path::Path) {
        assert!(crate::env::git()
            .args(["init", "-b", "main", "--bare", "-q"])
            .current_dir(path)
            .status()
            .unwrap()
            .success());
    }

    fn git_set_origin(repo: &std::path::Path, origin: &std::path::Path) {
        assert!(crate::env::git()
            .args(["remote", "add", "origin"])
            .arg(origin)
            .current_dir(repo)
            .status()
            .unwrap()
            .success());
    }

    fn git_status(path: &std::path::Path) -> String {
        let out = crate::env::git()
            .args(["status", "--porcelain"])
            .current_dir(path)
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    fn git_rev(path: &std::path::Path, rev: &str) -> String {
        let out = crate::env::git()
            .args(["rev-parse", rev])
            .current_dir(path)
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    fn git_branch(path: &std::path::Path) -> String {
        let out = crate::env::git()
            .args(["rev-parse", "--abbrev-ref", "HEAD"])
            .current_dir(path)
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    #[test]
    fn save_settings_commits_and_pushes_with_origin() {
        let temp = TempDir::new().unwrap();
        let origin = temp.path().join("origin.git");
        std::fs::create_dir_all(&origin).unwrap();
        git_bare(&origin);
        let home = temp.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        git_init(&home);
        git_set_origin(&home, &origin);

        save_settings(&home, &test_settings()).unwrap();

        assert!(
            git_status(&home).is_empty(),
            "settings save left repo dirty"
        );

        crate::push_workspace_repo_best_effort(&home);
        let branch = git_branch(&home);
        assert_eq!(
            git_rev(&origin, &format!("refs/heads/{branch}")),
            git_rev(&home, "HEAD"),
            "workspace origin should advance to the settings commit"
        );
    }

    #[test]
    fn workspace_settings_transaction_commits_scoped() {
        let temp = TempDir::new().unwrap();
        let home = temp.path();
        git_init(home);
        std::fs::write(home.join("unrelated.txt"), "dirty").unwrap();

        mutate_workspace_settings(home, "cairn: update settings", |root| {
            root.insert(
                serde_yaml::Value::String("buildServices".to_string()),
                serde_yaml::Value::Null,
            );
            Ok(())
        })
        .unwrap();

        let status = git_status(home);
        assert!(
            status.contains("unrelated.txt"),
            "unrelated stays dirty: {status:?}"
        );
        assert!(
            !status.contains("settings.yaml"),
            "settings.yaml committed: {status:?}"
        );
    }

    #[test]
    fn execution_queue_cap_defaults_and_clamps_to_one() {
        let empty: SettingsFile = serde_yaml::from_str("{}").unwrap();
        let settings = empty.to_settings();
        assert_eq!(settings.max_concurrent_executions, 6);

        let zeroed: SettingsFile = serde_yaml::from_str("maxConcurrentExecutions: 0\n").unwrap();
        let settings = zeroed.to_settings();
        assert_eq!(
            settings.max_concurrent_executions, 1,
            "there is no off value"
        );
        let serialized = serde_yaml::to_string(&SettingsFile::from_settings(&settings)).unwrap();
        assert!(serialized.contains("maxConcurrentExecutions: 1"));

        let dir = tempfile::tempdir().unwrap();
        let path = get_settings_path(dir.path());
        std::fs::write(
            &path,
            "maxConcurrentExecutions: 3\nmaxOpenChildrenPerThread: 25\n",
        )
        .unwrap();
        let loaded = load_settings(dir.path());
        assert_eq!(loaded.max_concurrent_executions, 3);
        save_settings(dir.path(), &loaded).unwrap();
        let saved = std::fs::read_to_string(&path).unwrap();
        assert!(!saved.contains("maxOpenChildrenPerThread"), "{saved}");
        assert!(saved.contains("maxConcurrentExecutions: 3"), "{saved}");
    }

    #[test]
    fn paced_executions_default_to_three_and_zero_turns_them_off() {
        let empty: SettingsFile = serde_yaml::from_str("{}").unwrap();
        assert_eq!(empty.to_settings().max_paced_executions, 3);
        let off: SettingsFile = serde_yaml::from_str("maxPacedExecutions: 0\n").unwrap();
        let settings = off.to_settings();
        assert_eq!(settings.max_paced_executions, 0, "zero is the off value");
        let negative: SettingsFile = serde_yaml::from_str("maxPacedExecutions: -2\n").unwrap();
        assert_eq!(negative.to_settings().max_paced_executions, 0);
        let serialized = serde_yaml::to_string(&SettingsFile::from_settings(&settings)).unwrap();
        assert!(serialized.contains("maxPacedExecutions: 0"), "{serialized}");
    }

    #[test]
    fn removed_git_settings_are_ignored_and_stripped_while_merge_type_round_trips() {
        let temp = TempDir::new().unwrap();
        let dir = temp.path();
        std::fs::write(
            get_settings_path(dir),
            "branchPrefix: legacy\npullOnMerge: false\nmergeType: rebase\n",
        )
        .unwrap();

        let settings = load_settings(dir);
        assert_eq!(settings.merge_type, MergeType::Rebase);

        save_settings(dir, &settings).unwrap();
        let yaml = std::fs::read_to_string(get_settings_path(dir)).unwrap();
        assert!(!yaml.contains("branchPrefix"), "{yaml}");
        assert!(!yaml.contains("pullOnMerge"), "{yaml}");
    }

    #[test]
    fn private_dedicated_process_ceiling_persists_through_update_settings() {
        let temp = TempDir::new().unwrap();
        let update = |ceiling| {
            update_settings(
                temp.path(),
                UpdateSettings {
                    private_dedicated_process_capacity: Some(ceiling),
                    ..Default::default()
                },
                &Default::default(),
            )
            .unwrap()
        };
        update(3);
        assert_eq!(
            load_settings(temp.path()).private_dedicated_process_capacity,
            Some(3),
            "the ceiling must reach settings.yaml, not only the returned DTO"
        );
        update(0);
        assert_eq!(
            load_settings(temp.path()).private_dedicated_process_capacity,
            None
        );
        let yaml = std::fs::read_to_string(get_settings_path(temp.path())).unwrap();
        assert!(
            !yaml.contains("privateDedicatedProcessCapacity"),
            "a cleared ceiling leaves no key behind: {yaml}"
        );
    }

    #[test]
    fn private_dedicated_process_capacity_is_an_opt_in_ceiling() {
        let absent: SettingsFile = serde_yaml::from_str("{}").unwrap();
        assert_eq!(
            absent.to_settings().private_dedicated_process_capacity,
            None
        );
        assert_eq!(
            SettingsFile::from_settings(&absent.to_settings()).private_dedicated_process_capacity,
            None,
            "an absent ceiling must not be persisted as a number"
        );

        let explicit: SettingsFile =
            serde_yaml::from_str("privateDedicatedProcessCapacity: 64\n").unwrap();
        let settings = explicit.to_settings();
        assert_eq!(settings.private_dedicated_process_capacity, Some(64));
        assert_eq!(
            SettingsFile::from_settings(&settings)
                .to_settings()
                .private_dedicated_process_capacity,
            Some(64)
        );

        let mut current = settings;
        apply_settings_update(
            &mut current,
            UpdateSettings {
                private_dedicated_process_capacity: Some(0),
                ..UpdateSettings::default()
            },
        );
        assert_eq!(current.private_dedicated_process_capacity, None);
        apply_settings_update(
            &mut current,
            UpdateSettings {
                private_dedicated_process_capacity: Some(3),
                ..UpdateSettings::default()
            },
        );
        assert_eq!(current.private_dedicated_process_capacity, Some(3));
    }

    #[test]
    fn test_settings_roundtrip() {
        let settings = Settings {
            max_thinking_tokens: Some(16000),
            merge_type: MergeType::Rebase,
            repo_target_sweep_days: 14,
            transcript_text_size: TranscriptTextSize::Large,
            transcript_density: TranscriptDensity::Relaxed,
            ..test_settings()
        };

        let file = SettingsFile::from_settings(&settings);
        let restored = file.to_settings();

        assert_eq!(restored.models, settings.models);
        assert_eq!(restored.max_thinking_tokens, settings.max_thinking_tokens);
        assert_eq!(restored.merge_type, settings.merge_type);
        assert_eq!(restored.repo_target_sweep_days, 14);
        assert!(restored.auto_start_jobs);
        assert_eq!(
            restored.thinking_display_mode,
            settings.thinking_display_mode
        );
        assert_eq!(restored.transcript_text_size, TranscriptTextSize::Large);
        assert_eq!(restored.transcript_density, TranscriptDensity::Relaxed);
    }

    #[test]
    fn save_settings_persists_transcript_log_and_seed_policy() {
        let temp = TempDir::new().unwrap();
        let settings = Settings {
            transcript_text_size: TranscriptTextSize::Large,
            transcript_density: TranscriptDensity::Relaxed,
            log_retention_days: 41,
            thread_compact_threshold: 0.55,
            seed_budget_tokens: 7_500,
            seed_eras: 9,
            ..test_settings()
        };
        let defaults = test_settings();
        assert_ne!(settings.transcript_text_size, defaults.transcript_text_size);
        assert_ne!(settings.transcript_density, defaults.transcript_density);
        assert_ne!(settings.log_retention_days, defaults.log_retention_days);
        assert_ne!(
            settings.thread_compact_threshold,
            defaults.thread_compact_threshold
        );
        assert_ne!(settings.seed_budget_tokens, defaults.seed_budget_tokens);
        assert_ne!(settings.seed_eras, defaults.seed_eras);

        save_settings(temp.path(), &settings).unwrap();
        let loaded = load_settings(temp.path());

        assert_eq!(loaded.transcript_text_size, TranscriptTextSize::Large);
        assert_eq!(loaded.transcript_density, TranscriptDensity::Relaxed);
        assert_eq!(loaded.log_retention_days, 41);
        assert_eq!(loaded.thread_compact_threshold, 0.55);
        assert_eq!(loaded.seed_budget_tokens, 7_500);
        assert_eq!(loaded.seed_eras, 9);
    }

    const OWNED_ELSEWHERE: &[(&str, &str)] = &[
        ("voice", "set_voice_preferences"),
        (EMBEDDING_INTENT_REVISION_KEY, "embedding intent edits"),
        ("tierDefaults", "retire_grid_in (TIER_GRID_KEYS)"),
        ("tiers", "retire_grid_in (TIER_GRID_KEYS)"),
        ("backends", "retire_grid_in (TIER_GRID_KEYS)"),
        ("activeBackend", "retire_grid_in (TIER_GRID_KEYS)"),
        ("mcpServers", "cairn-core config::mcp_servers"),
        (
            "sandboxDenyRead",
            "hand-edited YAML (load_sandbox_deny_read)",
        ),
        ("mcp", "hand-edited YAML (load_mcp_public_url)"),
        (
            "browserNetworkSensitiveNames",
            "hand-edited YAML (load_browser_network_sensitive_names)",
        ),
        ("buildServices", "mutate_build_services"),
        ("buildSlots", "set_fleet / mutate_fleet"),
        ("inference", "set_inference"),
        ("servedApi", "set_served_api"),
        ("webFetch", "cairn-core web_providers::upsert_options"),
        ("activeWebFetch", "cairn-core web_providers"),
        ("webSearch", "cairn-core web_providers::upsert_options"),
        ("activeWebSearch", "cairn-core web_providers"),
        ("search", "hand-edited YAML (search.webWhenThin)"),
        ("pdf", "cairn-core web_providers::upsert_options"),
        ("activePdf", "cairn-core web_providers"),
        (
            "zeroDataRetentionProviders",
            "hand-edited YAML (load_zero_data_retention_providers)",
        ),
        ("acceptedFenceCommands", "set_accepted_fence_command"),
        (UNFENCED_EXECUTORS_KEY, "mutate_unfenced_executors"),
        ("agySubscriptionTier", "migrate_legacy_agy_billing"),
        ("agyPlanChoice", "migrate_legacy_agy_billing"),
        ("legacyAgyBilling", "migrate_legacy_agy_billing"),
        ("eventLog", "hand-edited YAML (load_event_log_settings)"),
        ("archive", "hand-edited YAML (load_archive_settings)"),
        ("storage", "set_storage_settings"),
        ("judgment", "hand-edited YAML (load_judgment_settings)"),
    ];

    const SECTION_GAPS: &[&str] = &[
        "defaultRecipe",
        "activeBackend",
        "activePdf",
        "activeWebFetch",
        "activeWebSearch",
        "agySubscriptionTier",
        "agyPlanChoice",
        "legacyAgyBilling",
        "archive",
        "autoStartJobs",
        "branchPrefix",
        "browserNetworkSensitiveNames",
        "buildSlots",
        "defaultModel",
        "eventLog",
        "judgment",
        "maxOpenChildrenPerThread",
        "maxOpenPrsPerThread",
        "mcp",
        "mcpServers",
        "pdf",
        "preferredModels",
        "pullOnMerge",
        "sandboxDenyRead",
        "search",
        "subscriptionFees",
        "tierDefaults",
        "tiers",
        "backends",
        "voice",
        "webFetch",
        "webSearch",
        "zeroDataRetentionProviders",
        "acceptedFenceCommands",
        EMBEDDING_INTENT_REVISION_KEY,
    ];

    #[test]
    fn every_owned_settings_file_key_has_an_address_or_an_explicit_gap() {
        let owned = SETTINGS_DTO_KEYS
            .iter()
            .copied()
            .chain(OWNED_ELSEWHERE.iter().map(|(key, _)| *key));
        let gaps: Vec<_> = owned
            .filter(|key| {
                cairn_uri::SettingsSection::parse(key).is_none() && !SECTION_GAPS.contains(key)
            })
            .collect();
        assert!(
            gaps.is_empty(),
            "settings keys without a section URI or declared gap: {gaps:?}"
        );
        for &key in SECTION_GAPS {
            assert!(
                SETTINGS_DTO_KEYS.contains(&key)
                    || OWNED_ELSEWHERE.iter().any(|(owned, _)| *owned == key),
                "delete the obsolete settings gap {key}"
            );
            assert!(
                cairn_uri::SettingsSection::parse(key).is_none(),
                "remove {key} from the gaps"
            );
        }
    }

    fn settings_file_keys() -> &'static [&'static str] {
        struct FieldNames<'a>(&'a mut &'static [&'static str]);
        impl<'de> serde::Deserializer<'de> for FieldNames<'_> {
            type Error = serde::de::value::Error;
            fn deserialize_any<V: serde::de::Visitor<'de>>(
                self,
                _: V,
            ) -> Result<V::Value, Self::Error> {
                Err(serde::de::Error::custom("not a struct"))
            }
            fn deserialize_struct<V: serde::de::Visitor<'de>>(
                self,
                _: &'static str,
                fields: &'static [&'static str],
                _: V,
            ) -> Result<V::Value, Self::Error> {
                *self.0 = fields;
                Err(serde::de::Error::custom("fields captured"))
            }
            serde::forward_to_deserialize_any! {
                bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
                bytes byte_buf option unit unit_struct newtype_struct seq tuple
                tuple_struct map enum identifier ignored_any
            }
        }
        let mut fields: &'static [&'static str] = &[];
        let _ = SettingsFile::deserialize(FieldNames(&mut fields));
        fields
    }

    fn unowned_settings_keys<'a>(keys: &[&'a str]) -> Vec<&'a str> {
        keys.iter()
            .copied()
            .filter(|key| {
                !SETTINGS_DTO_KEYS.contains(key)
                    && !OWNED_ELSEWHERE.iter().any(|(owned, _)| owned == key)
            })
            .collect()
    }

    #[test]
    fn every_settings_file_key_has_a_writer() {
        let keys = settings_file_keys();
        assert!(keys.contains(&"buildSlots") && keys.contains(&"seedEras"));
        assert_eq!(
            unowned_settings_keys(keys),
            Vec::<&str>::new(),
            "add each key to SETTINGS_DTO_KEYS if save_settings writes it, \
             or to OWNED_ELSEWHERE naming the writer that does"
        );

        let mut with_new_field = keys.to_vec();
        with_new_field.push("brandNewSetting");
        assert_eq!(unowned_settings_keys(&with_new_field), ["brandNewSetting"]);

        for (key, writer) in OWNED_ELSEWHERE {
            assert!(
                keys.contains(key),
                "{key} ({writer}) is no SettingsFile key"
            );
            assert!(
                !SETTINGS_DTO_KEYS.contains(key),
                "{key} is listed as owned by both save_settings and {writer}"
            );
        }

        let serialized =
            serde_yaml::to_value(SettingsFile::from_settings(&test_settings())).unwrap();
        for key in serialized.as_mapping().unwrap().keys() {
            let key = key.as_str().unwrap();
            assert!(
                SETTINGS_DTO_KEYS.contains(&key),
                "from_settings writes {key}, which save_settings drops"
            );
        }
    }

    #[test]
    fn legacy_discord_settings_are_ignored() {
        let yaml = "channels:\n  discord:\n    enabled: true\n    guildId: '123'\n    inboundPolicy: obsolete\n  telegram:\n    enabled: true\n    chatId: '-456'\n";
        let settings = serde_yaml::from_str::<SettingsFile>(yaml)
            .unwrap()
            .to_settings();
        assert!(settings.channels.telegram.enabled);
        assert_eq!(settings.channels.telegram.chat_id, "-456");
        let serialized = serde_yaml::to_string(&SettingsFile::from_settings(&settings)).unwrap();
        assert!(!serialized.contains("discord:"));
    }

    #[test]
    fn channel_settings_yaml_roundtrip_and_defaults() {
        use crate::models::{ChannelsConfig, IMessageChannelConfig, TelegramChannelConfig};

        let defaults: SettingsFile = serde_yaml::from_str("channels:\n  imessage: {}\n").unwrap();
        let default_channel = defaults.to_settings().channels.imessage;
        assert!(!default_channel.enabled);
        assert_eq!(
            defaults.to_settings().channels.telegram,
            TelegramChannelConfig::default()
        );
        assert_eq!(defaults.to_settings().channels.default_project, None);

        let channels = ChannelsConfig {
            default_project: Some("cairn".to_string()),
            legacy_default_thread: None,
            preferred_transport: Some(
                cairn_common::conversation_provider::ConversationProvider::IMessage,
            ),
            imessage: IMessageChannelConfig {
                enabled: true,
                executor: Some("bglab-mac".to_string()),
                to: "+15551234567".to_string(),
                allow_from: vec!["+15551234567".to_string()],
            },
            telegram: TelegramChannelConfig {
                enabled: true,
                chat_id: "-1001234567890".to_string(),
                allow_from: vec!["123456789".to_string()],
            },
        };
        let settings = Settings {
            channels: channels.clone(),
            ..test_settings()
        };
        let file = SettingsFile::from_settings(&settings);
        let yaml = serde_yaml::to_string(&file).unwrap();
        assert!(yaml.contains("allowFrom"));
        assert!(yaml.contains("chatId"));
        assert!(!yaml.contains("botToken"));
        assert!(!yaml.contains("BOT_TOKEN"));
        assert_eq!(file.to_settings().channels, channels);

        let legacy_yaml = yaml
            .replace("channels:\n", "channels:\n  app: {purpose: old}\n")
            .replace(
                "  imessage:\n",
                "  imessage:\n    purpose: old\n    inboundPolicy: bounded\n    route: { question: true, permission: true, notify: false }\n",
            )
            .replace(
                "  telegram:\n",
                "  telegram:\n    purpose: old\n    inboundCapabilities: { permissions: true, answers: true, freeText: false }\n    route: { question: false, permission: false, notify: true }\n",
            );
        let legacy_settings = serde_yaml::from_str::<SettingsFile>(&legacy_yaml)
            .unwrap()
            .to_settings();
        assert_eq!(legacy_settings.channels, channels);
        let saved = serde_yaml::to_string(&SettingsFile::from_settings(&legacy_settings)).unwrap();
        for key in [
            "app:",
            "purpose:",
            "inboundPolicy:",
            "inboundCapabilities:",
            "route:",
        ] {
            assert!(legacy_yaml.contains(key));
            assert!(!saved.contains(key));
        }

        assert_eq!(
            serde_yaml::from_str::<SettingsFile>(&yaml)
                .unwrap()
                .to_settings()
                .channels,
            channels
        );
    }

    #[test]
    fn the_retired_fee_map_is_ignored_and_dropped_on_save() {
        let temp = TempDir::new().unwrap();
        std::fs::write(
            get_settings_path(temp.path()),
            "tiers: [sm, md, lg]\nsubscriptionFees:\n  claude: 200.0\nmergeType: squash\n",
        )
        .unwrap();
        let settings = load_settings(temp.path());
        save_settings(temp.path(), &settings).unwrap();
        let saved = std::fs::read_to_string(get_settings_path(temp.path())).unwrap();
        assert!(!saved.contains("subscriptionFees"), "{saved}");
        assert!(saved.contains("mergeType"), "{saved}");
    }

    #[test]
    fn the_retired_agent_mcp_transport_is_ignored() {
        let temp = TempDir::new().unwrap();
        std::fs::write(
            get_settings_path(temp.path()),
            "agents:\n  mcpTransport: http\nmergeType: rebase\n",
        )
        .unwrap();
        assert!(load_settings_file(temp.path()).is_ok());
        assert_eq!(load_settings(temp.path()).merge_type, MergeType::Rebase);
    }

    #[test]
    fn legacy_agy_billing_migration_is_idempotent() {
        let temp = TempDir::new().unwrap();
        std::fs::write(
            get_settings_path(temp.path()),
            "agySubscriptionTier: {id: ultra, name: Google AI Ultra, observedAt: 100}\nagyPlanChoice: ultra_5x\n",
        )
        .unwrap();
        save_settings(temp.path(), &load_settings(temp.path())).unwrap();
        let migrated = migrate_legacy_agy_billing(temp.path(), false)
            .unwrap()
            .unwrap();
        assert_eq!(migrated.tier.as_ref().unwrap().observed_at, 100);
        assert_eq!(migrated.plan_choice.as_deref(), Some("ultra_5x"));
        let file = load_settings_file(temp.path()).unwrap();
        assert!(file.agy_subscription_tier.is_none());
        assert!(file.agy_plan_choice.is_none());
        assert_eq!(
            migrate_legacy_agy_billing(temp.path(), false).unwrap(),
            Some(migrated)
        );
    }

    #[test]
    fn test_openrouter_routing_roundtrip() {
        use crate::models::{OpenRouterRouting, OpenRouterSort};

        let routing = OpenRouterRouting {
            zero_data_retention: true,
            sort: Some(OpenRouterSort::Throughput),
        };
        let settings = Settings {
            openrouter_routing: routing.clone(),
            ..test_settings()
        };

        let file = SettingsFile::from_settings(&settings);
        let restored = file.to_settings();
        assert_eq!(restored.openrouter_routing, routing);

        let yaml = serde_yaml::to_string(&file).unwrap();
        assert!(yaml.contains("openrouterRouting"));
        let parsed: SettingsFile = serde_yaml::from_str(&yaml).unwrap();
        assert_eq!(parsed.to_settings().openrouter_routing, routing);

        let empty = SettingsFile::from_settings(&test_settings());
        assert!(empty.openrouter_routing.is_none());
        let empty_yaml = serde_yaml::to_string(&empty).unwrap();
        assert!(!empty_yaml.contains("openrouterRouting"));
    }

    #[test]
    fn decision_model_is_set_cleared_and_omitted_when_unset() {
        let mut current = test_settings();
        apply_settings_update(
            &mut current,
            serde_json::from_value(serde_json::json!({ "decisionModel": " qwen36 " })).unwrap(),
        );
        assert_eq!(current.decision_model.as_deref(), Some("qwen36"));
        apply_settings_update(&mut current, UpdateSettings::default());
        assert_eq!(current.decision_model.as_deref(), Some("qwen36"));
        apply_settings_update(
            &mut current,
            serde_json::from_value(serde_json::json!({ "decisionModel": null })).unwrap(),
        );
        assert_eq!(current.decision_model, None);
        current.decision_model = Some("qwen36".into());
        apply_settings_update(
            &mut current,
            serde_json::from_value(serde_json::json!({ "decisionModel": "  " })).unwrap(),
        );
        assert_eq!(current.decision_model, None);
    }

    #[test]
    fn a_save_drops_the_retired_default_recipe() {
        let config = tempfile::tempdir().unwrap();
        let mut root: serde_yaml::Mapping =
            serde_yaml::from_str("defaultRecipe: chore\nhandWritten: kept\n").unwrap();
        merge_settings_keys(config.path(), &mut root, &test_settings()).unwrap();
        assert!(!root.contains_key("defaultRecipe"));
        assert_eq!(root["handWritten"], "kept");
    }

    #[test]
    fn repo_target_sweep_days_roundtrips_and_clamps_to_zero() {
        let negative: SettingsFile = serde_yaml::from_str("repoTargetSweepDays: -7\n").unwrap();
        assert_eq!(negative.to_settings().repo_target_sweep_days, 0);
    }

    #[test]
    fn test_yaml_serialization_disabled_thinking() {
        let file = SettingsFile {
            max_thinking_tokens: Some(None),
            ..Default::default()
        };

        let yaml = serde_yaml::to_string(&file).unwrap();
        let parsed: SettingsFile = serde_yaml::from_str(&yaml).unwrap();

        assert_eq!(parsed.max_thinking_tokens, Some(None));

        let settings = parsed.to_settings();
        assert_eq!(settings.max_thinking_tokens, None);
    }

    #[test]
    fn accepted_fence_commands_set_load_and_persist() {
        let temp = TempDir::new().unwrap();
        let dir = temp.path();
        std::fs::write(get_settings_path(dir), "logLevel: standard\n").unwrap();

        set_accepted_fence_command(dir, "proj-1", "bun run dev:instance", true).unwrap();
        assert_eq!(
            load_accepted_fence_commands(dir)
                .get("proj-1")
                .map(Vec::as_slice),
            Some(&["bun run dev:instance".to_string()][..])
        );

        set_accepted_fence_command(dir, "proj-1", "bun run dev:instance", true).unwrap();
        assert_eq!(load_accepted_fence_commands(dir)["proj-1"].len(), 1);

        set_accepted_fence_command(dir, "proj-1", "bun run dev:instance", false).unwrap();
        assert!(load_accepted_fence_commands(dir).is_empty());
    }

    #[test]
    fn toggling_a_build_service_is_surgical_and_preserves_other_settings() {
        use crate::build_services::BuildServiceConfig;
        let temp = TempDir::new().unwrap();
        let dir = temp.path();
        std::fs::write(get_settings_path(dir), "logLevel: verbose\n").unwrap();

        assert!(
            set_build_service_enabled(dir, "nope", true).is_err(),
            "a service this workspace never configured cannot be toggled"
        );
        assert!(load_build_services(dir).is_empty());

        let config: BuildServiceConfig =
            serde_yaml::from_str("start: [\"my-daemon\", \"--serve\"]\n").unwrap();
        upsert_build_service(dir, "my-daemon", &config).unwrap();

        set_build_service_enabled(dir, "my-daemon", false).unwrap();
        assert!(!load_build_services(dir)["my-daemon"].enabled);
        assert!(
            load_settings_file(dir).unwrap().build_services.is_some(),
            "toggle must write an explicit buildServices block"
        );

        set_build_service_enabled(dir, "my-daemon", true).unwrap();
        assert!(load_build_services(dir)["my-daemon"].enabled);

        assert_eq!(
            load_settings_file(dir).unwrap().log_level,
            Some(LogLevel::Verbose)
        );
    }

    #[test]
    fn a_legacy_default_thread_becomes_the_default_project() {
        let legacy: SettingsFile = serde_yaml::from_str(
            "channels:\n  defaultThread: cairn://p/CAIRN/3404\n  imessage:\n    enabled: true\n",
        )
        .unwrap();
        let settings = legacy.to_settings();
        assert_eq!(settings.channels.default_project.as_deref(), Some("cairn"));

        let explicit: SettingsFile = serde_yaml::from_str(
            "channels:\n  defaultThread: cairn://p/CAIRN/3404\n  defaultProject: other\n",
        )
        .unwrap();
        assert_eq!(
            explicit.to_settings().channels.default_project.as_deref(),
            Some("other")
        );

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            get_settings_path(dir.path()),
            "channels:\n  defaultThread: cairn://p/CAIRN/3404\n",
        )
        .unwrap();
        save_settings(dir.path(), &load_settings(dir.path())).unwrap();
        let saved = std::fs::read_to_string(get_settings_path(dir.path())).unwrap();
        assert!(!saved.contains("defaultThread"), "{saved}");
        assert_eq!(
            load_settings(dir.path())
                .channels
                .default_project
                .as_deref(),
            Some("cairn")
        );
    }

    #[test]
    fn separately_owned_channel_fields_survive_a_general_save_of_a_stale_snapshot() {
        use cairn_common::conversation_provider::ConversationProvider;

        let dir = tempfile::tempdir().unwrap();
        let mut settings = test_settings();
        settings.channels.default_project = Some("cairn".into());
        settings.channels.preferred_transport = Some(ConversationProvider::Telegram);
        save_settings(dir.path(), &settings).unwrap();

        let mut snapshot = test_settings().channels;
        snapshot.imessage.enabled = true;
        snapshot.default_project = Some("stale".into());
        update_settings(
            dir.path(),
            UpdateSettings {
                channels: Some(snapshot),
                ..UpdateSettings::default()
            },
            &Default::default(),
        )
        .unwrap();

        let channels = load_settings(dir.path()).channels;
        assert!(channels.imessage.enabled);
        assert_eq!(channels.default_project.as_deref(), Some("cairn"));
        assert_eq!(
            channels.preferred_transport,
            Some(ConversationProvider::Telegram)
        );
    }

    #[test]
    fn served_api_settings_are_surgical_and_survive_a_general_save() {
        let dir = tempfile::tempdir().unwrap();
        save_settings(dir.path(), &test_settings()).unwrap();
        let served = crate::served_api::ServedApiSettings {
            bind: Some("0.0.0.0:80".into()),
            load_wait_secs: Some(600),
            ..Default::default()
        };
        set_served_api(dir.path(), &served).unwrap();
        assert!(set_served_api(
            dir.path(),
            &crate::served_api::ServedApiSettings {
                bind: Some("nowhere".into()),
                ..Default::default()
            }
        )
        .is_err());
    }

    #[test]
    fn inference_settings_are_surgical_and_survive_a_general_save() {
        let dir = tempfile::tempdir().unwrap();
        save_settings(dir.path(), &test_settings()).unwrap();
        let link = crate::inference::InferenceSettings {
            profiles: [(
                "dsv4f-tp2".to_string(),
                crate::inference::InferenceProfileDeclaration {
                    verbs: Some([cairn_models_types::catalog::VerbKind::Session].into()),
                    ..Default::default()
                },
            )]
            .into(),
            ..Default::default()
        };
        set_inference(dir.path(), &link).unwrap();
        assert!(set_inference(
            dir.path(),
            &crate::inference::InferenceSettings {
                profiles: [("r".to_string(), Default::default())].into(),
                ..Default::default()
            }
        )
        .is_err());
    }

    #[test]
    fn a_settings_file_naming_the_retired_bginf_link_still_loads() {
        let dir = tempfile::tempdir().unwrap();
        save_settings(dir.path(), &test_settings()).unwrap();
        let path = get_settings_path(dir.path());
        let mut text = std::fs::read_to_string(&path).unwrap();
        text.push_str(
            "inference:\n  bginf:\n    url: http://10.20.20.16:4100\n    machines: {halo: fedora}\n  profiles:\n    dsv4f-tp2: {verbs: [session]}\n",
        );
        std::fs::write(&path, text).unwrap();

        assert!(load_settings_file(dir.path()).is_ok());
        let loaded = load_inference(dir.path());
        assert!(loaded.retired_bginf_link);
        assert!(loaded.profiles.contains_key("dsv4f-tp2"));

        let kept = crate::inference::InferenceSettings {
            profiles: loaded.profiles.clone(),
            ..Default::default()
        };
        set_inference(dir.path(), &kept).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(!text.contains("bginf"), "{text}");
    }

    #[test]
    fn upsert_and_delete_build_service_round_trip() {
        use crate::build_services::{BuildServiceConfig, ReadyProbe};
        let temp = TempDir::new().unwrap();
        let dir = temp.path();

        let mut env = HashMap::new();
        env.insert("FOO".to_string(), "bar".to_string());
        let cfg = BuildServiceConfig {
            enabled: true,
            start: vec!["mycache".into(), "--serve".into()],
            ready: Some(ReadyProbe::tcp("127.0.0.1:5000")),
            state_dir: Some("{cairnHome}/mycache".into()),
            write: vec!["{worktrees}/**/out/**".into()],
            env,
            launch_env: HashMap::new(),
        };
        upsert_build_service(dir, "mycache", &cfg).unwrap();

        let map = load_build_services(dir);
        assert!(map.contains_key("mycache"));

        delete_build_service(dir, "mycache").unwrap();
        let after = load_build_services(dir);
        assert!(after.is_empty());
    }

    #[test]
    fn archive_settings_default_beside_the_database_and_survive_a_save() {
        let temp = TempDir::new().unwrap();
        let dir = temp.path();
        std::fs::write(
            get_settings_path(dir),
            "logLevel: standard\narchive:\n  path: /Volumes/Cold/cairn-archive\n",
        )
        .unwrap();
        let loaded = load_archive_settings(dir);
        assert_eq!(
            loaded.root(dir),
            std::path::PathBuf::from("/Volumes/Cold/cairn-archive")
        );
        let home = ArchiveSettings {
            path: Some("~/cold".into()),
            ..ArchiveSettings::default()
        };
        assert_eq!(home.root(dir), dirs::home_dir().unwrap().join("cold"));
    }

    #[test]
    fn archive_tiering_settings_default_and_survive_a_save() {
        let temp = TempDir::new().unwrap();
        let dir = temp.path();
        let unset = load_archive_settings(dir);
        assert_eq!(unset.hot_window_days(), 30);
        assert_eq!(unset.hot_window_secs(), 30 * 86_400);
        assert_eq!(unset.db_budget_bytes(), 30_000_000_000);
        assert_eq!(unset.estimate_bytes_per_event_row, None);

        std::fs::write(
            get_settings_path(dir),
            "archive:\n  hotWindowDays: 7\n  dbBudgetGb: 2\n  estimateBytesPerEventRow: 1500\n",
        )
        .unwrap();
        save_settings(dir, &load_settings(dir)).unwrap();
        let loaded = load_archive_settings(dir);
        assert_eq!(loaded.hot_window_days(), 7);
        assert_eq!(loaded.db_budget_bytes(), 2_000_000_000);
        assert_eq!(loaded.estimate_bytes_per_event_row, Some(1500));
    }

    #[test]
    fn web_fetch_pdf_and_active_selectors_persist_across_save() {
        let temp = TempDir::new().unwrap();
        let dir = temp.path();
        let yaml = r#"logLevel: standard
webFetch:
  firecrawl:
    onlyMainContent: false
activeWebFetch: jina
webSearch:
  brave:
    count: 7
activeWebSearch: brave
pdf:
  bmd: {}
activePdf: bmd
futureUserKey:
  nested: preserved
"#;
        std::fs::write(get_settings_path(dir), yaml).unwrap();

        let settings = load_settings(dir);
        save_settings(dir, &settings).unwrap();
        let after = load_settings_file(dir).unwrap();
        assert_eq!(after.active_web_fetch.as_deref(), Some("jina"));

        let raw: serde_yaml::Value =
            serde_yaml::from_str(&std::fs::read_to_string(get_settings_path(dir)).unwrap())
                .unwrap();
        assert_eq!(
            raw.get("futureUserKey")
                .and_then(|value| value.get("nested"))
                .and_then(serde_yaml::Value::as_str),
            Some("preserved")
        );
    }

    #[test]
    fn malformed_settings_fail_closed_without_changing_bytes() {
        let temp = TempDir::new().unwrap();
        let path = get_settings_path(temp.path());
        let malformed = b"mergeType: [unterminated\n";
        std::fs::write(&path, malformed).unwrap();

        save_settings(temp.path(), &test_settings()).unwrap_err();
        assert_eq!(std::fs::read(&path).unwrap(), malformed);
    }

    #[test]
    fn concurrent_partial_settings_updates_preserve_disjoint_fields() {
        use std::sync::{Arc, Barrier};

        let temp = TempDir::new().unwrap();
        save_settings(temp.path(), &test_settings()).unwrap();
        let home = Arc::new(temp.path().to_path_buf());
        let barrier = Arc::new(Barrier::new(3));

        let prefix_home = Arc::clone(&home);
        let prefix_barrier = Arc::clone(&barrier);
        let prefix = std::thread::spawn(move || {
            prefix_barrier.wait();
            update_settings(
                &prefix_home,
                UpdateSettings {
                    ..UpdateSettings::default()
                },
                &Default::default(),
            )
            .unwrap();
        });

        let reports_home = Arc::clone(&home);
        let reports_barrier = Arc::clone(&barrier);
        let reports = std::thread::spawn(move || {
            reports_barrier.wait();
            update_settings(
                &reports_home,
                UpdateSettings {
                    bug_reports: Some(false),
                    ..UpdateSettings::default()
                },
                &Default::default(),
            )
            .unwrap();
        });

        barrier.wait();
        prefix.join().unwrap();
        reports.join().unwrap();

        let settings = load_settings(&home);
        assert!(!settings.bug_reports);
    }

    #[test]
    fn atomic_workspace_write_leaves_valid_yaml_without_temporary_artifacts() {
        let temp = TempDir::new().unwrap();
        save_settings(temp.path(), &test_settings()).unwrap();

        let raw = std::fs::read_to_string(get_settings_path(temp.path())).unwrap();
        serde_yaml::from_str::<serde_yaml::Value>(&raw).unwrap();
        let entries = std::fs::read_dir(temp.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<Vec<_>>();
        assert_eq!(entries, vec![std::ffi::OsString::from("settings.yaml")]);
    }

    #[test]
    fn test_legacy_custom_models_assigned_by_position() {
        let yaml = r#"
preferredModels:
  - custom-model-v2
  - sonnet
"#;
        let file: SettingsFile = serde_yaml::from_str(yaml).unwrap();
        let grid = file.legacy_grid();

        let claude = &grid.backends["claude"];
        assert_eq!(claude["sm"].model, Model::new("custom-model-v2"));
    }

    #[test]
    fn an_explicit_tier_defaults_map_wins_over_a_legacy_active_backend() {
        let yaml = r#"
activeBackend: codex
tierDefaults:
  lg: claude
tiers:
  - sm
  - md
  - lg
backends:
  claude:
    lg:
      model: opus
"#;
        let grid = serde_yaml::from_str::<SettingsFile>(yaml)
            .unwrap()
            .legacy_grid();
        assert_eq!(grid.tier_defaults["lg"], "claude");
        assert!(!grid.tier_defaults.contains_key("sm"));
        assert!(!grid.tier_defaults.contains_key("md"));
    }
}

#[cfg(test)]
mod fleet_settings_tests {
    #[test]
    fn host_memory_group_settings_preserve_authority_and_publish_valid_changes_only() {
        let temp = tempfile::TempDir::new().unwrap();
        let dir = temp.path();
        let mut inventory = crate::fleet::FleetConfig::default();
        for id in ["account-a", "account-b"] {
            inventory.remote_executors.insert(
                id.into(),
                serde_json::from_value(serde_json::json!({
                    "host": "host.example", "sshUser": id,
                    "binaryPath": "/opt/cairn-exec", "cairnHome": "/home/account/.cairn",
                    "executorId": id, "deviceId": format!("{id}-device"),
                    "displayName": id, "projectIds": []
                }))
                .unwrap(),
            );
        }
        super::set_fleet(dir, &inventory).unwrap();
        let groups = std::collections::BTreeMap::from([(
            "shared-host".into(),
            crate::fleet::HostMemoryGroup {
                member_executor_ids: vec!["account-a".into(), "account-b".into()],
                this_runner_is_admission_authority: true,
            },
        )]);
        let published = std::cell::Cell::new(false);
        super::set_host_memory_groups(dir, groups.clone(), |config| {
            assert_eq!(config.host_memory_groups, groups);
            published.set(true);
        })
        .unwrap();
        assert!(published.get());
        super::set_fleet(dir, &inventory).unwrap();
        assert_eq!(
            super::read_fleet_strict(dir).unwrap().host_memory_groups,
            groups
        );
        let mut removal = inventory.clone();
        removal.remote_executors.remove("account-a");
        assert!(super::set_fleet(dir, &removal).is_err());
        let mut invalid = groups.clone();
        invalid
            .get_mut("shared-host")
            .unwrap()
            .member_executor_ids
            .push("unknown".into());
        assert!(
            super::set_host_memory_groups(dir, invalid, |_| panic!("invalid change adopted"))
                .is_err()
        );
        assert_eq!(
            super::read_fleet_strict(dir).unwrap().host_memory_groups,
            groups
        );
        super::set_host_memory_groups(dir, Default::default(), |_| {}).unwrap();
        let mut forged = inventory;
        forged.host_memory_groups = groups;
        super::set_fleet(dir, &forged).unwrap();
        assert!(super::read_fleet_strict(dir)
            .unwrap()
            .host_memory_groups
            .is_empty());
    }

    use super::SettingsFile;

    #[test]
    fn fleet_config_is_config_only_and_round_trips() {
        let yaml = r#"
buildSlots:
  capacityWaitHorizonSeconds: 900
  defaultTimeoutSeconds: 1800
  cpuAdmission:
    entryUtilization: 0.8
    clearUtilization: 0.65
    entryWindowMs: 20000
    clearWindowMs: 10000
"#;
        let file: SettingsFile = serde_yaml::from_str(yaml).unwrap();
        let fleet = &file.fleet().unwrap().unwrap();
        assert_eq!(
            fleet
                .resolve_executor_policy("executor-without-override")
                .cpu_admission,
            fleet.cpu_admission
        );
    }

    #[test]
    fn the_retired_acquisition_deadline_does_not_become_a_wait_horizon() {
        let file: SettingsFile = serde_yaml::from_str(
            "buildSlots:\n  acquisitionDeadlineSeconds: 15\n  defaultTimeoutSeconds: 1800\n",
        )
        .unwrap();
        let fleet = &file.fleet().unwrap().unwrap();
        assert_eq!(
            fleet.capacity_wait_horizon_seconds, 600,
            "the retired key names a quantity this field is not, so it supplies nothing"
        );

        let laundered: SettingsFile =
            serde_yaml::from_str("buildSlots:\n  capacityWaitHorizonSeconds: 20\n").unwrap();
        let laundered = laundered.fleet().unwrap().unwrap();
        assert!(
            laundered.validate().is_err(),
            "no new horizon this short can be written"
        );
    }

    #[test]
    fn a_leftover_horizon_is_healed_where_the_config_is_read() {
        use tempfile::TempDir;

        let temp = TempDir::new().unwrap();
        std::fs::write(
            super::get_settings_path(temp.path()),
            "buildSlots:\n  capacityWaitHorizonSeconds: 20\n  defaultTimeoutSeconds: 1800\n",
        )
        .unwrap();
        let loaded = super::load_fleet(temp.path());
        assert_eq!(loaded.capacity_wait_horizon_seconds, 600);
        assert!(
            loaded.validate().is_ok(),
            "what load hands out must be something save would accept"
        );
    }

    #[test]
    fn remote_executor_inventory_round_trips_without_secret_fields() {
        let yaml = r#"
buildSlots:
  remoteExecutors:
    linux-builder:
      host: bglab-ub.local
      sshUser: dev
      binaryPath: /opt/cairn/cairn-exec
      cairnHome: /home/dev/.cairn
      executorId: linux-builder
      deviceId: linux-builder-device
      displayName: Linux builder
      projectIds: [0f25d369-6e5b-4f5d-b590-b7652d895b4e]
      extraSshArgs: [-4]
"#;
        let file: SettingsFile = serde_yaml::from_str(yaml).unwrap();
        let fleet = &file.fleet().unwrap().unwrap();
        fleet.validate().unwrap();

        let serialized = serde_yaml::to_string(&file).unwrap();
        let reparsed: SettingsFile = serde_yaml::from_str(&serialized).unwrap();
        assert_eq!(reparsed.fleet().unwrap(), file.fleet().unwrap());
        let serialized_lower = serialized.to_ascii_lowercase();
        for forbidden in ["token:", "credential:", "grant:", "secret:"] {
            assert!(
                !serialized_lower.contains(forbidden),
                "settings serialized forbidden secret field {forbidden}"
            );
        }
    }

    #[test]
    fn a_settings_file_naming_the_retired_tunnel_port_still_loads_its_fleet() {
        let temp = tempfile::TempDir::new().unwrap();
        let yaml = r#"
buildSlots:
  machineServices:
    axon/axon:
      machines:
        local: {}
  remoteExecutors:
    bglab-ub:
      host: bglab-ub.local
      sshUser: dev
      binaryPath: /home/dev/.local/bin/cairn-exec
      cairnHome: /home/dev/.cairn-exec
      executorId: bglab-ub
      deviceId: bglab-ub-device
      displayName: bglab-ub
      projectIds: []
      tunnelPort: 43849
      extraSshArgs: [-4]
  drainedMachines:
    - bglab-mac
"#;
        std::fs::write(super::get_settings_path(temp.path()), yaml).unwrap();
        let fleet = super::load_fleet(temp.path());
        let remote = fleet
            .remote_executors
            .get("bglab-ub")
            .expect("enrollment survives");
        assert_eq!(remote.host.as_deref(), Some("bglab-ub.local"));
        assert_eq!(remote.extra_ssh_args, vec!["-4".to_string()]);
        assert_eq!(remote.legacy_tunnel_port, Some(43_849));
        assert!(fleet.is_machine_drained("bglab-mac"));
        assert!(!fleet.machine_services.is_empty());
        let selections = fleet.machine_services.clone();
        super::set_fleet(temp.path(), &fleet).unwrap();
        let serialized = std::fs::read_to_string(super::get_settings_path(temp.path())).unwrap();
        assert!(!serialized.contains("tunnelPort"));
        let reopened = super::load_fleet(temp.path());
        assert!(reopened.remote_executors.contains_key("bglab-ub"));
        assert!(reopened.is_machine_drained("bglab-mac"));
        assert_eq!(reopened.machine_services, selections);
        assert_eq!(
            reopened.remote_executors["bglab-ub"].legacy_tunnel_port,
            None
        );
        std::fs::write(super::get_settings_path(temp.path()), yaml).unwrap();
        super::mutate_fleet(temp.path(), |_| Ok(()), |_| {}).unwrap();
        assert_eq!(super::load_fleet(temp.path()).machine_services, selections);
        assert_eq!(
            super::load_fleet(temp.path()).remote_executors["bglab-ub"].extra_ssh_args,
            vec!["-4".to_string()]
        );
        std::fs::write(super::get_settings_path(temp.path()), yaml).unwrap();
        assert!(super::migrate_desktop_automation(temp.path())
            .unwrap()
            .is_none());
    }

    #[test]
    fn set_fleet_keeps_the_roles_on_disk_and_mutate_fleet_changes_them() {
        use crate::fleet::{FleetConfig, MachineRole, COLOCATED_EXECUTOR_ID};
        let temp = tempfile::TempDir::new().unwrap();
        let dir = temp.path();

        let stale = super::load_fleet(dir);
        let published = std::cell::RefCell::new(Vec::new());
        super::mutate_fleet(
            dir,
            |fleet| {
                fleet.set_machine_role(COLOCATED_EXECUTOR_ID, MachineRole::InferenceOnly);
                Ok(())
            },
            |fleet| published.borrow_mut().push(fleet.role_executor_ids()),
        )
        .unwrap();
        assert_eq!(
            published.into_inner(),
            vec![vec![(
                COLOCATED_EXECUTOR_ID.to_string(),
                MachineRole::InferenceOnly
            )]],
            "the written roles are published"
        );

        super::set_fleet(dir, &stale).unwrap();
        assert_eq!(
            super::load_fleet(dir).machine_role(COLOCATED_EXECUTOR_ID),
            MachineRole::InferenceOnly,
            "a stale whole-fleet write does not undo the role"
        );

        let mut forged = super::load_fleet(dir);
        forged.set_machine_role(COLOCATED_EXECUTOR_ID, MachineRole::General);
        super::set_fleet(dir, &forged).unwrap();
        assert_eq!(
            super::load_fleet(dir).machine_role(COLOCATED_EXECUTOR_ID),
            MachineRole::InferenceOnly
        );

        std::fs::write(
            super::get_settings_path(dir),
            "buildSlots: [not, a, mapping]\n",
        )
        .unwrap();
        assert!(super::mutate_fleet(dir, |_| Ok(()), |_: &FleetConfig| {}).is_err());
    }

    #[test]
    fn set_fleet_cannot_plant_remove_or_restore_machine_services() {
        use crate::fleet::{FleetConfig, MachineSelection, MachineServiceKey};
        let temp = tempfile::TempDir::new().unwrap();
        let dir = temp.path();
        let key: MachineServiceKey = "axon/axon".parse().unwrap();
        let mut forged = FleetConfig::default();
        forged
            .machine_services
            .select(key.clone(), "local", MachineSelection::default())
            .unwrap();

        super::set_fleet(dir, &forged).unwrap();
        assert!(
            super::load_fleet(dir).machine_services.is_empty(),
            "a snapshot cannot plant a selection"
        );
        super::mutate_fleet(
            dir,
            |fleet| {
                fleet.machine_services = forged.machine_services.clone();
                Ok(())
            },
            |_| {},
        )
        .unwrap();
        super::set_fleet(dir, &FleetConfig::default()).unwrap();
        assert_eq!(
            super::load_fleet(dir).machine_services,
            forged.machine_services,
            "an omitted row cannot remove a selection"
        );
    }

    #[test]
    fn set_fleet_preserves_only_the_disks_legacy_desktop_selection() {
        use crate::fleet::FleetConfig;
        let temp = tempfile::TempDir::new().unwrap();
        let dir = temp.path();
        let legacy = "desktopAutomation:\n  enabled: true\n  machines:\n    local: {}\n";
        let forged: FleetConfig = serde_yaml::from_str(legacy).unwrap();
        super::set_fleet(dir, &forged).unwrap();
        assert!(super::load_fleet(dir).machine_services.is_empty());
        std::fs::write(
            super::get_settings_path(dir),
            format!(
                "buildSlots:\n{}",
                legacy
                    .lines()
                    .map(|line| format!("  {line}\n"))
                    .collect::<String>()
            ),
        )
        .unwrap();
        let expected = super::load_fleet(dir).machine_services;
        assert!(!expected.is_empty());
        super::set_fleet(dir, &FleetConfig::default()).unwrap();
        assert_eq!(super::load_fleet(dir).machine_services, expected);
    }

    #[test]
    fn the_desktop_automation_conversion_is_persisted_once() {
        use crate::fleet::{MachineServiceKey, AXON_MACHINE_SERVICE};
        let temp = tempfile::TempDir::new().unwrap();
        let dir = temp.path();
        std::fs::write(
            super::get_settings_path(dir),
            "voice:\n  enabled: false\nbuildSlots:\n  desktopAutomation:\n    enabled: true\n    machines:\n      local:\n        binary: /Applications/Axon.app/Contents/Resources/bin/axon\n      bgsrv-mac:\n        enabled: true\n",
        )
        .unwrap();
        let key: MachineServiceKey = AXON_MACHINE_SERVICE.parse().unwrap();
        assert_eq!(
            super::load_fleet(dir)
                .machine_services
                .machines_for(&key)
                .len(),
            2,
            "a read before the conversion is written already sees it"
        );
        super::migrate_desktop_automation(dir).unwrap().unwrap();
        let written = std::fs::read_to_string(super::get_settings_path(dir)).unwrap();
        assert!(!written.contains("desktopAutomation"), "{written}");
        assert!(written.contains("machineServices"), "{written}");
        assert!(written.contains("voice:"), "unrelated settings survive");
        assert!(super::migrate_desktop_automation(dir).unwrap().is_none());
        assert_eq!(
            std::fs::read_to_string(super::get_settings_path(dir)).unwrap(),
            written,
            "a second run writes nothing"
        );
        let fleet = super::load_fleet(dir);
        assert_eq!(
            fleet
                .machine_services
                .selection(&key, "local")
                .and_then(crate::fleet::MachineSelection::override_command),
            Some("/Applications/Axon.app/Contents/Resources/bin/axon")
        );
        assert!(fleet
            .machine_services
            .selection(&key, "bgsrv-mac")
            .is_some());
    }

    #[test]
    fn set_fleet_preserves_unrelated_settings_and_reopens() {
        use crate::fleet::FleetConfig;
        use tempfile::TempDir;

        let temp = TempDir::new().unwrap();
        let dir = temp.path();
        std::fs::write(super::get_settings_path(dir), "logLevel: standard\n").unwrap();
        let config = FleetConfig {
            executor_listener: Some(crate::fleet::ExecutorListenerSettings {
                bind: "0.0.0.0:3850".into(),
                advertised_endpoints: vec!["runner.tailnet:3850".into()],
            }),
            capacity_wait_horizon_seconds: 120,
            default_timeout_seconds: 900,
            cpu_admission: cairn_common::executor_protocol::StallInstrumentPolicy {
                entry: 0.82,
                clear: 0.68,
                entry_window_ms: 20_000,
                clear_window_ms: 10_000,
            },
            memory_admission: cairn_common::executor_protocol::StallInstrumentPolicy {
                entry: 0.15,
                clear: 0.03,
                entry_window_ms: 10_000,
                clear_window_ms: 30_000,
            },
            ..FleetConfig::default()
        };

        super::set_fleet(dir, &config).unwrap();

        assert_eq!(super::load_fleet(dir), config);
        let yaml = std::fs::read_to_string(super::get_settings_path(dir)).unwrap();
        assert!(yaml.contains("logLevel: standard"));
    }

    #[test]
    fn invalid_active_profile_heals_on_load_but_is_rejected_on_save() {
        use crate::fleet::{FleetConfig, DEFAULT_PLACEMENT_PROFILE};
        use tempfile::TempDir;

        let temp = TempDir::new().unwrap();
        std::fs::write(
            super::get_settings_path(temp.path()),
            "buildSlots:\n  activePlacementProfile: vanished\n",
        )
        .unwrap();
        assert_eq!(
            super::load_fleet(temp.path()).active_placement_profile,
            DEFAULT_PLACEMENT_PROFILE
        );

        let invalid = FleetConfig {
            active_placement_profile: "vanished".into(),
            ..FleetConfig::default()
        };
        assert!(super::set_fleet(temp.path(), &invalid).is_err());
    }

    #[test]
    fn built_in_profiles_cannot_be_shadowed_or_deleted() {
        use crate::fleet::{built_in_placement_profiles, FleetConfig, DEFAULT_PLACEMENT_PROFILE};

        let mut fleet = FleetConfig::default();
        let profile = built_in_placement_profiles()[DEFAULT_PLACEMENT_PROFILE].clone();
        assert!(fleet
            .save_placement_profile(DEFAULT_PLACEMENT_PROFILE.into(), profile)
            .is_err());
        assert!(fleet
            .delete_placement_profile(DEFAULT_PLACEMENT_PROFILE)
            .is_err());
    }

    #[test]
    fn fleet_validation_rejects_an_invalid_workspace_cpu_fallback() {
        let mut fleet = crate::fleet::FleetConfig::default();
        fleet.cpu_admission.clear = fleet.cpu_admission.entry;
        assert!(fleet.validate().is_err());
        let mut fleet = crate::fleet::FleetConfig::default();
        fleet.memory_admission.clear = fleet.memory_admission.entry;
        assert!(fleet.validate().is_err());
    }
}

#[cfg(test)]
mod enabled_provider_tests {
    use super::*;
    use tempfile::TempDir;

    fn write_settings(dir: &std::path::Path, yaml: &str) {
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(get_settings_path(dir), yaml).unwrap();
    }

    fn recorded(dir: &std::path::Path) -> Option<Vec<String>> {
        load_settings_file(dir).unwrap().enabled_providers
    }

    #[test]
    fn an_unmigrated_workspace_still_sees_every_shipped_provider() {
        let file: SettingsFile = serde_yaml::from_str("tiers: [sm, md, lg]\n").unwrap();
        let expected: Vec<String> = cairn_models_types::catalog::PROVIDER_CATALOG
            .iter()
            .filter(|entry| !entry.built_in && !entry.opt_in)
            .map(|entry| entry.key.to_string())
            .collect();
        let enabled = file.to_settings().enabled_providers;
        assert_eq!(enabled, expected);
        assert!(!enabled
            .iter()
            .any(|key| key == cairn_models_types::catalog::AGY_BACKEND_KEY));
    }

    #[test]
    fn migration_keeps_every_provider_the_workspace_depends_on() {
        let temp = TempDir::new().unwrap();
        write_settings(
            temp.path(),
            r#"
tiers:
  - sm
  - md
  - lg
tierDefaults:
  sm: ollama
  md: claude
  lg: claude
routeCallsViaOpenRouter: true
"#,
        );

        let enabled = migrate_enabled_providers(
            temp.path(),
            &["opencode-go".to_string(), "native".to_string()],
        )
        .unwrap()
        .unwrap();

        assert_eq!(
            enabled,
            vec!["claude", "openrouter", "opencode-go", "ollama"]
        );
        assert_eq!(recorded(temp.path()).unwrap(), enabled);
    }

    #[test]
    fn a_legacy_global_backend_installs_the_provider_it_named() {
        let temp = TempDir::new().unwrap();
        write_settings(temp.path(), "activeBackend: codex\ntiers: [sm, md, lg]\n");
        let enabled = migrate_enabled_providers(temp.path(), &[])
            .unwrap()
            .unwrap();
        assert_eq!(enabled, vec!["codex"]);
    }

    #[test]
    fn a_fresh_workspace_records_no_providers_and_still_saves_settings() {
        for yaml in ["", "tiers: [sm, md, lg]\n"] {
            let temp = TempDir::new().unwrap();
            write_settings(temp.path(), yaml);
            let enabled = migrate_enabled_providers(temp.path(), &[])
                .unwrap()
                .unwrap();
            assert!(enabled.is_empty(), "{yaml:?}: {enabled:?}");
            assert_eq!(recorded(temp.path()).unwrap(), Vec::<String>::new());

            let settings = update_settings(
                temp.path(),
                UpdateSettings {
                    orphan_cleanup_days: Some(5),
                    ..Default::default()
                },
                &Default::default(),
            )
            .unwrap();
            assert!(settings.enabled_providers.is_empty());
            assert_eq!(settings.orphan_cleanup_days, 5);
        }
    }

    #[test]
    fn implicit_tiers_with_a_claude_login_keep_claude() {
        let temp = TempDir::new().unwrap();
        write_settings(temp.path(), "tiers: [sm, md, lg]\n");
        let enabled = migrate_enabled_providers(temp.path(), &["claude".to_string()])
            .unwrap()
            .unwrap();
        assert_eq!(enabled, vec!["claude"]);
    }

    #[test]
    fn an_api_key_only_workspace_keeps_that_provider() {
        let temp = TempDir::new().unwrap();
        write_settings(temp.path(), "");
        let enabled = migrate_enabled_providers(temp.path(), &["openrouter".to_string()])
            .unwrap()
            .unwrap();
        assert_eq!(enabled, vec!["openrouter"]);
    }

    #[test]
    fn enablement_is_recorded_once_and_never_re_derived_from_credentials() {
        let temp = TempDir::new().unwrap();
        write_settings(temp.path(), "tiers: [sm, md, lg]\n");
        let first = migrate_enabled_providers(temp.path(), &["claude".to_string()])
            .unwrap()
            .unwrap();
        assert_eq!(first, vec!["claude"]);

        let second = migrate_enabled_providers(temp.path(), &["ollama".to_string()]).unwrap();
        assert!(second.is_none(), "the migration must not run twice");
        assert_eq!(recorded(temp.path()).unwrap(), first);
    }

    #[test]
    fn a_built_in_provider_leaves_enabled_providers_and_is_never_added() {
        let temp = TempDir::new().unwrap();
        write_settings(
            temp.path(),
            "enabledProviders:\n  - claude\n  - inference\n",
        );
        assert_eq!(
            retire_built_in_providers(temp.path()).unwrap(),
            vec!["inference"]
        );
        assert_eq!(recorded(temp.path()).unwrap(), vec!["claude"]);
        assert!(retire_built_in_providers(temp.path()).unwrap().is_empty());

        update_settings(
            temp.path(),
            UpdateSettings {
                enabled_providers: Some(vec!["claude".to_string(), "inference".to_string()]),
                ..Default::default()
            },
            &Default::default(),
        )
        .unwrap_err();
        assert_eq!(recorded(temp.path()).unwrap(), vec!["claude"]);
    }

    #[test]
    fn removing_openrouter_while_calls_route_through_it_is_refused() {
        let temp = TempDir::new().unwrap();
        write_settings(
            temp.path(),
            r#"
enabledProviders:
  - claude
  - openrouter
tiers: [sm, md, lg]
tierDefaults:
  sm: claude
  md: claude
  lg: claude
routeCallsViaOpenRouter: true
"#,
        );

        update_settings(
            temp.path(),
            UpdateSettings {
                enabled_providers: Some(vec!["claude".to_string()]),
                ..Default::default()
            },
            &Default::default(),
        )
        .unwrap_err();

        let settings = update_settings(
            temp.path(),
            UpdateSettings {
                enabled_providers: Some(vec!["claude".to_string()]),
                route_calls_via_openrouter: Some(false),
                ..Default::default()
            },
            &Default::default(),
        )
        .unwrap();
        assert_eq!(settings.enabled_providers, vec!["claude"]);
    }

    #[test]
    fn an_unknown_or_empty_provider_set_is_refused() {
        let temp = TempDir::new().unwrap();
        write_settings(
            temp.path(),
            "enabledProviders: [claude]\ntiers: [sm, md, lg]\n",
        );

        update_settings(
            temp.path(),
            UpdateSettings {
                enabled_providers: Some(vec!["claude".to_string(), "gemini".to_string()]),
                ..Default::default()
            },
            &Default::default(),
        )
        .unwrap_err();

        update_settings(
            temp.path(),
            UpdateSettings {
                enabled_providers: Some(Vec::new()),
                ..Default::default()
            },
            &Default::default(),
        )
        .unwrap_err();
    }

    use crate::allotment::{model_ref, AllotmentEntry};

    fn enabled(keys: &[&str]) -> Vec<String> {
        keys.iter().map(|key| key.to_string()).collect()
    }

    fn migrate(dir: &std::path::Path, keys: &[&str]) -> Option<Vec<String>> {
        migrate_models(dir, &enabled(keys)).unwrap()
    }

    fn converted(dir: &std::path::Path) -> ModelsConfig {
        load_settings(dir).models.expect("models was written")
    }

    fn band(models: &ModelsConfig, id: &str) -> Vec<String> {
        models
            .expand(
                &[AllotmentEntry::Pool(id.into())],
                &crate::allotment::unplaced,
            )
            .unwrap()
            .candidates
            .iter()
            .map(|candidate| model_ref(&candidate.model))
            .collect()
    }

    #[test]
    fn the_operators_grid_converts_with_shipped_cells_counted() {
        let temp = TempDir::new().unwrap();
        write_settings(
            temp.path(),
            "enabledProviders: [claude, codex, opencode-go]\n\
             tierDefaults: {sm: claude, md: opencode-go, lg: codex}\n\
             backends:\n  opencode-go:\n    md: {model: glm-5.3, options: {reasoningEffort: high}}\n",
        );
        let notes = migrate(temp.path(), &["claude", "codex", "opencode-go"]).unwrap();
        let models = converted(temp.path());
        models.validate().unwrap();
        assert_eq!(
            band(&models, "md"),
            [
                "claude/sonnet",
                "codex/gpt-5.6-terra",
                "opencode-go/glm-5.3"
            ]
        );
        assert_eq!(band(&models, "sm"), ["claude/haiku", "codex/gpt-5.6-luna"]);
        assert_eq!(band(&models, "lg"), ["claude/opus", "codex/gpt-5.6-sol"]);
        assert!(models
            .ladder
            .iter()
            .all(|rung| rung.model.backend != "openrouter"));
        assert_eq!(models.conversion_notes, notes);
        assert_eq!(models.default_models, [AllotmentEntry::Pool("md".into())]);
    }

    #[test]
    fn the_conversion_writes_models_beside_the_grid_and_a_second_run_changes_nothing() {
        let temp = TempDir::new().unwrap();
        write_settings(
            temp.path(),
            "enabledProviders: [claude]\ntierDefaults: {sm: claude, md: claude, lg: claude}\ndecisionModel: claude/lg\n",
        );
        assert!(migrate(temp.path(), &["claude"]).is_some());
        let after_first = std::fs::read_to_string(get_settings_path(temp.path())).unwrap();
        assert!(after_first.contains("tierDefaults"), "{after_first}");
        assert!(
            after_first.contains("decisionModel: claude/lg"),
            "{after_first}"
        );
        assert!(after_first.contains("models:"), "{after_first}");
        let settings = load_settings(temp.path());

        assert_eq!(migrate(temp.path(), &["claude", "codex"]), None);
        let after_second = std::fs::read_to_string(get_settings_path(temp.path())).unwrap();
        assert_eq!(after_first, after_second);

        update_settings(
            temp.path(),
            UpdateSettings {
                bug_reports: Some(false),
                ..Default::default()
            },
            &Default::default(),
        )
        .unwrap();
        assert_eq!(converted(temp.path()), settings.models.unwrap());
        let saved = std::fs::read_to_string(get_settings_path(temp.path())).unwrap();
        assert!(!saved.contains("tierDefaults"), "{saved}");
        assert!(saved.contains("decisionModel: claude/opus"), "{saved}");
        assert!(!retire_tier_keys(temp.path()).unwrap());
    }

    #[test]
    fn a_save_before_conversion_keeps_the_grid() {
        let temp = TempDir::new().unwrap();
        write_settings(
            temp.path(),
            "enabledProviders: [claude]\ntierDefaults: {sm: claude, md: claude, lg: claude}\n",
        );
        update_settings(
            temp.path(),
            UpdateSettings {
                bug_reports: Some(false),
                ..Default::default()
            },
            &Default::default(),
        )
        .unwrap();
        let saved = std::fs::read_to_string(get_settings_path(temp.path())).unwrap();
        assert!(saved.contains("tierDefaults"), "{saved}");
        assert!(retire_tier_keys(temp.path()).is_err());
    }

    #[test]
    fn a_model_in_two_tiers_keeps_the_higher_cell() {
        let temp = TempDir::new().unwrap();
        write_settings(
            temp.path(),
            "backends:\n  claude:\n    sm: {model: haiku}\n    md: {model: sonnet, options: {reasoningEffort: low}}\n    lg: {model: sonnet, options: {reasoningEffort: xhigh}}\n",
        );
        migrate(temp.path(), &["claude"]).unwrap();
        let models = converted(temp.path());
        assert_eq!(band(&models, "lg"), ["claude/sonnet"]);
        assert!(band(&models, "md").is_empty());
    }

    #[test]
    fn stored_rung_efforts_load_and_are_retired_from_the_file() {
        let temp = TempDir::new().unwrap();
        write_settings(
            temp.path(),
            "models:\n  pools:\n  - id: lg\n    description: large\n    band: {min: 0.5}\n  ladder:\n  - model: claude/opus\n    level: 0.8\n    effort: 0.9\n    options: {fastMode: true}\n  - model: codex/gpt-6-astra\n    level: 0.7\n    effortLevel: high\n  - model: claude/haiku\n    level: 0.1\n  defaultModels: [lg]\n",
        );
        let before = converted(temp.path());
        assert_eq!(before.ladder.len(), 3);

        assert!(retire_rung_efforts(temp.path()).unwrap());
        let written = std::fs::read_to_string(get_settings_path(temp.path())).unwrap();
        assert!(!written.contains("effort"), "{written}");
        assert!(written.contains("fastMode: true"), "{written}");
        assert_eq!(converted(temp.path()), before);

        assert!(!retire_rung_efforts(temp.path()).unwrap());
        assert_eq!(
            std::fs::read_to_string(get_settings_path(temp.path())).unwrap(),
            written
        );
    }

    #[test]
    fn stored_ladder_levels_become_bands_with_every_model_kept() {
        let temp = TempDir::new().unwrap();
        let entries = [
            ("claude/haiku", 0.13, false),
            ("codex/gpt-6-luna", 0.13, true),
            ("openrouter/~deepseek/deepseek-flash-latest", 0.13, false),
            ("ollama/qwen3.8:27b-mlx", 0.13, false),
            ("custom:acc_e0880682/dsv4-flash", 0.13, false),
            ("claude/sonnet", 0.38, false),
            ("codex/gpt-6.1-terra", 0.38, true),
            ("openrouter/anthropic/claude-haiku-5.5", 0.38, false),
            ("ollama/qwen3.8:latest", 0.38, false),
            ("claude/opus", 0.63, false),
            ("codex/gpt-6.1-sol", 0.63, true),
            ("openrouter/meta/muse-spark-open", 0.63, false),
            ("openrouter/moonshotai/kimi-k3", 0.63, false),
            ("claude/fable", 0.88, false),
            ("codex/gpt-6-astra", 0.88, true),
            ("claude/bare-number", 0.5, false),
        ];
        let mut yaml = String::from(
            "enabledProviders: [claude, codex]\nmodels:\n  pools:\n  - id: sm\n    description: small\n    band:\n      min: 0.0\n  - id: md\n    description: medium\n    band:\n      min: 0.25\n  - id: lg\n    description: large\n    band:\n      min: 0.5\n  - id: xl\n    description: The hardest work, above lg.\n    band:\n      min: 0.75\n  ladder:\n",
        );
        for (model, level, fast) in entries {
            if model == "claude/bare-number" {
                yaml.push_str(&format!("  - model: {model}\n    level: {level}\n"));
                continue;
            }
            yaml.push_str(&format!(
                "  - model: {model}\n    level:\n      value: {level}\n      source: seeded\n      from: converted from a tier\n"
            ));
            if fast {
                yaml.push_str("    options:\n      fastMode: false\n");
            }
        }
        yaml.push_str("  - model: claude/unplaced\n  defaultModels:\n  - md\n");
        write_settings(temp.path(), &yaml);
        let before = converted(temp.path());

        assert!(retire_ladder_levels(temp.path()).unwrap());
        let written = std::fs::read_to_string(get_settings_path(temp.path())).unwrap();
        assert!(!written.contains("level"), "{written}");
        assert!(!written.contains("min:"), "{written}");
        assert!(written.contains("enabledProviders"), "{written}");
        assert_eq!(written.matches("fastMode: false").count(), 4, "{written}");
        let models = converted(temp.path());
        assert_eq!(models, before);
        models.validate().unwrap();
        let pools: Vec<(&str, &str)> = models
            .pools
            .iter()
            .map(|pool| (pool.id.as_str(), pool.label()))
            .collect();
        assert_eq!(
            pools,
            [
                ("xl", "XL"),
                ("lg", "Large"),
                ("md", "Medium"),
                ("sm", "Small")
            ]
        );
        assert_eq!(models.ladder.len(), entries.len() + 1);
        for (model, level, fast) in entries {
            let rung = models
                .rung(&crate::allotment::parse_model_ref(model).unwrap())
                .unwrap();
            let expected = match level {
                l if l >= 0.75 => "xl",
                l if l >= 0.5 => "lg",
                l if l >= 0.25 => "md",
                _ => "sm",
            };
            assert_eq!(rung.band.as_deref(), Some(expected), "{model}");
            assert_eq!(rung.options.contains_key("fastMode"), fast, "{model}");
        }
        assert_eq!(
            models
                .rung(&crate::allotment::parse_model_ref("claude/unplaced").unwrap())
                .unwrap()
                .band,
            None
        );
        assert_eq!(band(&models, "lg").len(), 5);
        let archive = std::fs::read_to_string(temp.path().join(RETIRED_LEVELS_FILE)).unwrap();
        assert!(archive.contains("min: 0.75"), "{archive}");
        assert!(archive.contains("value: 0.88"), "{archive}");

        assert!(!retire_ladder_levels(temp.path()).unwrap());
        assert_eq!(
            std::fs::read_to_string(get_settings_path(temp.path())).unwrap(),
            written
        );
    }

    #[test]
    fn an_update_naming_an_unknown_pool_is_refused() {
        let temp = TempDir::new().unwrap();
        migrate(temp.path(), &["claude"]);
        let mut models = converted(temp.path());
        models.default_models = vec![AllotmentEntry::Pool("xl".into())];
        update_settings(
            temp.path(),
            UpdateSettings {
                models: Some(models),
                ..Default::default()
            },
            &Default::default(),
        )
        .unwrap_err();
    }

    #[test]
    fn removing_a_provider_takes_it_off_the_ladder_and_out_of_its_pools() {
        let temp = TempDir::new().unwrap();
        write_settings(
            temp.path(),
            "enabledProviders: [claude, codex]\ntiers: [sm, md, lg, myth]\n\
             backends:\n  claude:\n    sm: {model: haiku}\n    md: {model: sonnet}\n    lg: {model: opus}\n    myth: {model: fable}\n  codex:\n    myth: {model: gpt-5.6-sol}\n",
        );
        migrate(temp.path(), &["claude", "codex"]);
        let settings = update_settings(
            temp.path(),
            UpdateSettings {
                enabled_providers: Some(enabled(&["claude"])),
                ..Default::default()
            },
            &Default::default(),
        )
        .unwrap();
        let models = settings.models.unwrap();
        assert!(models
            .ladder
            .iter()
            .all(|rung| rung.model.backend != "codex"));
        assert_eq!(band(&models, "myth"), ["claude/fable"]);
        assert_eq!(converted(temp.path()), models);
    }

    fn set_enabled(dir: &std::path::Path, keys: &[&str]) -> ModelsConfig {
        update_settings(
            dir,
            UpdateSettings {
                enabled_providers: Some(enabled(keys)),
                ..Default::default()
            },
            &Default::default(),
        )
        .unwrap()
        .models
        .unwrap()
    }

    #[test]
    fn adding_a_provider_places_its_shipped_cells_on_the_ladder() {
        let temp = TempDir::new().unwrap();
        write_settings(temp.path(), "enabledProviders: [codex]\n");
        migrate(temp.path(), &[]);
        assert!(converted(temp.path()).ladder.is_empty());

        let models = set_enabled(temp.path(), &["codex", "claude"]);
        models.validate().unwrap();
        assert_eq!(band(&models, "lg"), ["claude/opus"]);
        assert_eq!(band(&models, "md"), ["claude/sonnet"]);
        assert_eq!(band(&models, "sm"), ["claude/haiku"]);
        assert!(models
            .ladder
            .iter()
            .all(|rung| rung.model.backend != "codex"));
        assert_eq!(converted(temp.path()), models);

        let removed = set_enabled(temp.path(), &["codex"]);
        assert!(removed.ladder.is_empty());
        let again = set_enabled(temp.path(), &["codex", "claude"]);
        assert_eq!(band(&again, "lg"), ["claude/opus"]);

        let agy = set_enabled(temp.path(), &["codex", "claude", "agy"]);
        assert_eq!(band(&agy, "lg"), ["agy/gemini-4-carbon", "claude/opus"]);
    }

    #[test]
    fn adding_a_provider_never_moves_what_the_user_placed() {
        let temp = TempDir::new().unwrap();
        write_settings(
            temp.path(),
            "enabledProviders: [codex]\nmodels:\n  pools:\n    - {id: lg, band: true}\n    - {id: md, band: true}\n    - {id: sm, band: true}\n  ladder:\n    - {model: claude/opus, band: md}\n",
        );
        let models = set_enabled(temp.path(), &["codex", "claude"]);
        assert_eq!(band(&models, "md"), ["claude/opus"]);
        assert!(band(&models, "lg").is_empty());
        assert_eq!(models.ladder.len(), 1);

        let mut ladder = ModelsConfig {
            pools: models.pools.clone(),
            ladder: vec![crate::allotment::Rung {
                model: crate::allotment::parse_model_ref("codex/gpt-5.6-sol").unwrap(),
                band: Some("sm".into()),
                options: Default::default(),
            }],
            ..ModelsConfig::default()
        };
        let grid = load_settings_file(temp.path()).unwrap().legacy_grid();
        assert!(ladder.place_provider(&grid.as_tiers(), "codex").is_empty());
        assert_eq!(band(&ladder, "sm"), ["codex/gpt-5.6-sol"]);
    }
}

#[cfg(test)]
mod owned_drain_tests {
    use super::*;
    use crate::drain::*;
    use cairn_common::identity::PrincipalRef;

    fn principal() -> PrincipalRef {
        PrincipalRef::Human {
            issuer: "test".into(),
            subject: "operator".into(),
            organization: None,
        }
    }

    #[test]
    fn legacy_import_is_durable_before_publication_and_only_at_settings_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let yaml = "buildSlots:\n  drainedMachines: [local, remote]\n";
        std::fs::write(get_settings_path(dir.path()), yaml).unwrap();
        let dto: crate::fleet::FleetConfig =
            serde_yaml::from_str("drainedMachines: [local]").unwrap();
        assert!(!dto.is_machine_drained("colocated"));
        let outcome = load_fleet_authoritative(dir.path(), |fleet| {
            let persisted = std::fs::read_to_string(get_settings_path(dir.path())).unwrap();
            assert!(!persisted.contains("drainedMachines"));
            assert!(persisted.contains("drains:"));
            assert!(fleet.is_machine_drained("colocated"));
            assert!(fleet.is_machine_drained("remote"));
        })
        .unwrap();
        assert!(outcome.durability_warning.is_none());
        let record = &outcome.value.drains.records("colocated")[0];
        assert_eq!(record.provenance, DrainProvenance::LegacyUnknown);
        let before = std::fs::read(get_settings_path(dir.path())).unwrap();
        let reloaded = load_fleet_authoritative(dir.path(), |_| {}).unwrap().value;
        assert_eq!(reloaded.drains, outcome.value.drains);
        assert_eq!(
            std::fs::read(get_settings_path(dir.path())).unwrap(),
            before
        );
    }

    #[test]
    fn malformed_and_conflicting_new_state_refuses_load_without_publication_or_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let invalid = [
            "buildSlots: [invalid]",
            "buildSlots:\n  drains: null",
            "buildSlots:\n  drains: {version: 2, machines: {}, liftReceipts: {}, removalReceipts: {}}",
            "buildSlots:\n  drains: {version: 1, machines: {}, liftReceipts: {}}",
            "buildSlots:\n  drainedMachines: [local]\n  drains: {version: 1, machines: {}, liftReceipts: {}, removalReceipts: {}}",
            "buildSlots:\n  drainedMachines: [local, local]",
            "buildSlots:\n  drainedMachines: [null]",
            "[not-a-mapping]",
            "buildSlots: [",
        ];
        for yaml in invalid {
            std::fs::write(get_settings_path(dir.path()), yaml).unwrap();
            let error =
                load_fleet_authoritative(dir.path(), |_| panic!("invalid state must not publish"))
                    .unwrap_err();
            assert!(!error.is_empty());
            assert_eq!(
                std::fs::read_to_string(get_settings_path(dir.path())).unwrap(),
                yaml
            );
            assert!(set_fleet(dir.path(), &crate::fleet::FleetConfig::default()).is_err());
        }
    }

    #[test]
    fn stale_and_forged_whole_fleet_snapshots_cannot_erase_or_resurrect_owned_state() {
        let dir = tempfile::tempdir().unwrap();
        let stale = crate::fleet::FleetConfig::default();
        mutate_fleet(
            dir.path(),
            |fleet| {
                fleet
                    .drains
                    .impose_operator("machine", &principal(), "repair", &[], 1)
            },
            |_| {},
        )
        .unwrap();
        let imposed = load_fleet_authoritative(dir.path(), |_| {}).unwrap().value;
        set_fleet(dir.path(), &stale).unwrap();
        assert_eq!(load_fleet(dir.path()).drains, imposed.drains);
        let frozen = imposed
            .drains
            .prepare_removal_records("machine", &principal(), "device")
            .unwrap();
        mutate_fleet(
            dir.path(),
            |fleet| {
                fleet.drains.apply_removal(RemovalApplication {
                    install_id: "install".into(),
                    operation_id: "removal".into(),
                    provenance: "proof".into(),
                    frozen,
                })
            },
            |_| {},
        )
        .unwrap();
        let cleared = load_fleet_authoritative(dir.path(), |_| {}).unwrap().value;
        set_fleet(dir.path(), &imposed).unwrap();
        assert_eq!(load_fleet(dir.path()).drains, cleared.drains);
        assert_eq!(cleared.drains.machine_revision("machine"), 2);
        assert_eq!(cleared.drains.removal_receipts().len(), 1);
        let mut forged = stale;
        forged
            .drains
            .impose_operator("other", &principal(), "injected", &[], 1)
            .unwrap();
        set_fleet(dir.path(), &forged).unwrap();
        assert_eq!(load_fleet(dir.path()).drains, cleared.drains);
    }

    #[test]
    fn settings_saves_and_desktop_conversion_preserve_owned_authority() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(get_settings_path(dir.path()), "buildSlots:\n  drainedMachines: [local]\n  desktopAutomation:\n    enabled: true\n    machines:\n      local: {enabled: true}\n").unwrap();
        save_settings(dir.path(), &load_settings(dir.path())).unwrap();
        let expected = load_fleet_authoritative(dir.path(), |_| {})
            .unwrap()
            .value
            .drains;
        migrate_desktop_automation(dir.path()).unwrap();
        save_settings(dir.path(), &load_settings(dir.path())).unwrap();
        assert_eq!(
            load_fleet_authoritative(dir.path(), |_| {})
                .unwrap()
                .value
                .drains,
            expected
        );
    }

    #[test]
    fn an_undecodable_fleet_block_neither_defaults_nor_erases_general_settings() {
        let dir = tempfile::tempdir().unwrap();
        let path = get_settings_path(dir.path());
        let yaml = "maxConcurrentExecutions: 2\nbuildSlots:\n  futureFleetField: kept\n  drains:\n    version: 99\n    machines: {local: [{owner: future}]}\n    liftReceipts: {}\n    removalReceipts: {}\n";
        std::fs::write(&path, yaml).unwrap();
        let raw_slots = |bytes: &str| {
            serde_yaml::from_str::<serde_yaml::Value>(bytes).unwrap()["buildSlots"].clone()
        };
        let original_slots = raw_slots(yaml);

        assert!(read_fleet_strict(dir.path()).is_err());
        assert!(load_fleet_authoritative(dir.path(), |_| panic!("must not publish")).is_err());
        assert!(mutate_fleet(dir.path(), |_| Ok(()), |_| panic!("must not publish")).is_err());
        assert!(set_fleet(dir.path(), &crate::fleet::FleetConfig::default()).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), yaml);

        let mut settings = load_settings(dir.path());
        assert_eq!(settings.max_concurrent_executions, 2);

        save_settings(dir.path(), &settings).unwrap();
        let normalized = std::fs::read_to_string(&path).unwrap();
        assert_eq!(raw_slots(&normalized), original_slots);
        save_settings(dir.path(), &load_settings(dir.path())).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), normalized);

        settings.log_retention_days = 3;
        save_settings(dir.path(), &settings).unwrap();
        update_settings(
            dir.path(),
            UpdateSettings {
                bug_reports: Some(false),
                ..UpdateSettings::default()
            },
            &Default::default(),
        )
        .unwrap();
        let saved = std::fs::read_to_string(&path).unwrap();
        assert_eq!(raw_slots(&saved), original_slots);
        let reloaded = load_settings(dir.path());
        assert_eq!(reloaded.max_concurrent_executions, 2);
        assert_eq!(reloaded.log_retention_days, 3);
        assert!(!reloaded.bug_reports);
        assert!(read_fleet_strict(dir.path()).is_err());

        std::fs::write(&path, "buildSlots: null\n").unwrap();
        assert!(read_fleet_strict(dir.path()).is_err());
    }

    #[test]
    fn mutation_failure_does_not_change_file_or_publish() {
        let dir = tempfile::tempdir().unwrap();
        load_fleet_authoritative(dir.path(), |_| {}).unwrap();
        let before = std::fs::read(get_settings_path(dir.path())).unwrap();
        let error = mutate_fleet(
            dir.path(),
            |fleet| {
                fleet
                    .drains
                    .impose_operator("machine", &principal(), "repair", &[], 1)?;
                Err::<(), _>("injected before commit".into())
            },
            |_| panic!("failed mutation must not publish"),
        )
        .unwrap_err();
        assert_eq!(error, "injected before commit");
        assert_eq!(
            std::fs::read(get_settings_path(dir.path())).unwrap(),
            before
        );
    }

    #[test]
    fn atomic_replacement_failure_preserves_owned_drain_and_has_no_receipt_or_publication() {
        let dir = tempfile::tempdir().unwrap();
        mutate_fleet(
            dir.path(),
            |fleet| {
                fleet
                    .drains
                    .impose_operator("machine", &principal(), "repair", &[], 1)
            },
            |_| {},
        )
        .unwrap();
        let before = read_fleet_strict(dir.path()).unwrap();
        let path = get_settings_path(dir.path());
        let bytes = std::fs::read(&path).unwrap();
        let backup = dir.path().join("settings.backup");
        let application = LiftApplication {
            install_id: "install".into(),
            workspace_id: "workspace".into(),
            authorization_event_id: "event".into(),
            attempt_id: "attempt".into(),
            claim_id: "claim".into(),
            actor: "execution.fleet".into(),
            kind: "lift_drain".into(),
            executor_id: "machine".into(),
            drain_key: "machine".into(),
            accepted_owner: DrainOwner::Operator,
            operator_generation: before.drains.records("machine")[0].generation,
            machine_revision: before.drains.machine_revision("machine"),
            report_id: "lift-drain:attempt".into(),
        };
        let result = mutate_fleet_committed(
            dir.path(),
            |fleet| {
                let receipt = fleet.drains.apply_lift(application.clone())?;
                std::fs::rename(&path, &backup).unwrap();
                // WHY: a directory fails the replace even under root, where a
                // permission fixture would pass.
                std::fs::create_dir(&path).unwrap();
                Ok(receipt)
            },
            |_| panic!("a failed atomic replacement must not publish"),
        );
        std::fs::remove_dir(&path).unwrap();
        std::fs::rename(&backup, &path).unwrap();
        result.unwrap_err();
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        let unchanged = read_fleet_strict(dir.path()).unwrap();
        assert_eq!(unchanged.drains, before.drains);
        assert!(unchanged.drains.lift_receipts().is_empty());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);

        let outcome = mutate_fleet_committed(
            dir.path(),
            |fleet| fleet.drains.apply_lift(application),
            |fleet| assert!(!fleet.is_machine_drained("machine")),
        )
        .unwrap();
        assert_eq!(outcome.value.outcome, LiftOutcome::Cleared);
        let committed = read_fleet_strict(dir.path()).unwrap();
        assert_eq!(committed.drains.machine_revision("machine"), 2);
        assert_eq!(committed.drains.lift_receipts().len(), 1);
    }

    #[test]
    fn unreadable_settings_are_errors_not_an_empty_authoritative_fleet() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(get_settings_path(dir.path())).unwrap();
        assert!(
            load_fleet_authoritative(dir.path(), |_| panic!("unreadable must not publish"))
                .is_err()
        );
        assert!(load_settings_file(dir.path()).is_err());
    }

    #[test]
    fn post_replacement_sync_error_is_committed_and_published_not_retryable_failure() {
        let dir = tempfile::tempdir().unwrap();
        let mut published = None;
        let outcome = mutate_fleet_with_sync(
            dir.path(),
            |fleet| {
                fleet
                    .drains
                    .impose_operator("machine", &principal(), "repair", &[], 1)?;
                Ok(17)
            },
            |fleet| {
                published = Some(fleet.clone());
            },
            |_| Err("injected directory sync failure after replacement".into()),
        )
        .unwrap();
        assert_eq!(outcome.value, 17);
        assert!(outcome
            .durability_warning
            .unwrap()
            .contains("after replacement"));
        let persisted = load_fleet_authoritative(dir.path(), |_| {}).unwrap().value;
        assert_eq!(published.unwrap().drains, persisted.drains);
        assert!(persisted.is_machine_drained("machine"));
    }

    #[test]
    fn concurrent_mutations_publish_every_fresh_revision_in_commit_order() {
        let dir = tempfile::tempdir().unwrap();
        let revisions = std::sync::Mutex::new(Vec::new());
        std::thread::scope(|scope| {
            for n in 0..8 {
                let dir = dir.path();
                let revisions = &revisions;
                scope.spawn(move || {
                    mutate_fleet(
                        dir,
                        |fleet| {
                            fleet.drains.impose_thread(
                                "machine",
                                &format!("thread-{n}"),
                                &principal(),
                                "test",
                                &[],
                                n,
                            )
                        },
                        |fleet| {
                            revisions
                                .lock()
                                .unwrap()
                                .push(fleet.drains.machine_revision("machine"))
                        },
                    )
                    .unwrap();
                });
            }
        });
        assert_eq!(*revisions.lock().unwrap(), (1..=8).collect::<Vec<_>>());
        let fleet = load_fleet_authoritative(dir.path(), |_| {}).unwrap().value;
        assert_eq!(fleet.drains.records("machine").len(), 8);
        assert_eq!(fleet.drains.machine_revision("machine"), 8);
    }
}
