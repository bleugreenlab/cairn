use cairn_common::logging::LogLevel;
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::HashMap;

use crate::allotment::{LegacyTiers, ModelsConfig};
use crate::legacy_presets::{
    default_claude_presets, default_grid, tier_defaults_from_single_backend, LEGACY_TIERS,
};
use crate::models::{
    ChannelsConfig, ExternalReplyMode, MergeType, Model, OpenRouterRouting, Preset, Settings,
    ThinkingDisplayMode, TranscriptDensity, TranscriptTextSize,
};

use super::judgment::JudgmentSettings;
use super::migration::LegacyAgyBilling;
use super::sections::{ArchiveSettings, EventLogSettings, McpEndpointSettings, UnfencedExecutor};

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

fn deserialize_max_thinking_tokens<'de, D>(deserializer: D) -> Result<Option<Option<i32>>, D::Error>
where
    D: Deserializer<'de>,
{
    let value: Option<i32> = Option::deserialize(deserializer)?;
    Ok(Some(value))
}

pub(super) fn parse_fleet_block(
    slots: &serde_yaml::Value,
) -> Result<crate::fleet::FleetConfig, String> {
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
    pub(super) tier_defaults: Option<HashMap<String, String>>,
    #[serde(default, skip_serializing)]
    pub(super) tiers: Option<Vec<String>>,
    #[serde(default, skip_serializing)]
    pub(super) backends: Option<HashMap<String, HashMap<String, Preset>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) models: Option<ModelsConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) enabled_providers: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) decision_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) image_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) speech_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) embedding_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) embedding_intent_revision: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_servers: Option<HashMap<String, cairn_packs::server_config::McpServerConfig>>,

    #[serde(default, skip_serializing)]
    pub(super) active_backend: Option<String>,

    #[serde(default, skip_serializing)]
    pub(super) default_model: Option<Model>,
    #[serde(default, skip_serializing)]
    pub(super) preferred_models: Option<Vec<Model>>,

    #[serde(default, deserialize_with = "deserialize_max_thinking_tokens")]
    pub(super) max_thinking_tokens: Option<Option<i32>>,
    #[serde(default)]
    pub(super) merge_type: Option<MergeType>,
    #[serde(default, skip_serializing)]
    #[allow(dead_code)]
    pub(super) auto_start_jobs: Option<bool>,
    #[serde(default)]
    pub(super) orphan_cleanup_days: Option<i32>,
    #[serde(default)]
    pub(super) repo_target_sweep_days: Option<i32>,
    #[serde(default)]
    pub(super) bug_reports: Option<bool>,
    #[serde(default)]
    pub(super) thinking_display_mode: Option<ThinkingDisplayMode>,
    #[serde(default)]
    pub(super) transcript_text_size: Option<TranscriptTextSize>,
    #[serde(default)]
    pub(super) transcript_density: Option<TranscriptDensity>,
    #[serde(default)]
    pub(super) log_level: Option<LogLevel>,
    #[serde(default)]
    pub(super) log_retention_days: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) updates: Option<cairn_common::update_channel::UpdatesSettings>,
    #[serde(default)]
    pub(super) max_concurrent_executions: Option<i32>,
    #[serde(default)]
    pub(super) max_paced_executions: Option<i32>,
    #[serde(default)]
    pub(super) thread_compact_threshold: Option<f64>,
    #[serde(default)]
    pub(super) seed_budget_tokens: Option<i32>,
    #[serde(default)]
    pub(super) seed_eras: Option<i32>,
    #[serde(default)]
    pub(super) external_replies: Option<ExternalReplyMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) sandbox_deny_read: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) mcp: Option<McpEndpointSettings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) browser_network_sensitive_names: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) build_services: Option<HashMap<String, crate::build_services::BuildServiceConfig>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(
        rename = "buildSlots",
        deserialize_with = "deserialize_raw_build_slots"
    )]
    pub(super) build_slots: Option<serde_yaml::Value>,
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
    pub(super) openrouter_routing: Option<OpenRouterRouting>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) agy_subscription_tier: Option<crate::models::AgySubscriptionTier>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) agy_plan_choice: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) legacy_agy_billing: Option<LegacyAgyBilling>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zero_data_retention_providers: Option<Vec<String>>,
    #[serde(
        default,
        rename = "routeCallsViaOpenRouter",
        skip_serializing_if = "Option::is_none"
    )]
    pub(super) route_calls_via_openrouter: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) private_dedicated_process_capacity: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) channels: Option<ChannelsConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) accepted_fence_commands: Option<HashMap<String, Vec<String>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) unfenced_executors: Option<Vec<UnfencedExecutor>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) event_log: Option<EventLogSettings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) archive: Option<ArchiveSettings>,
    // WHY: kept opaque so an invalid storage block cannot take unrelated
    // security settings down with it; the storage loader validates it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) storage: Option<serde_yaml::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) judgment: Option<JudgmentSettings>,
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

    pub(super) fn depended_on_providers(&self, credentialed: &[String]) -> Vec<String> {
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

pub(super) fn non_blank(model: &Option<String>) -> Option<String> {
    model.clone().filter(|model| !model.trim().is_empty())
}
