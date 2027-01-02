use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

use super::approved_commands::ApprovedCommandSpec;
use super::caches::ProjectCaches;
use super::contribution::ContributionSettings;
use super::landing::LandingSettings;
use super::previews::PreviewSettings;
use crate::contextual_packages::ContextualPackagesConfig;
use crate::models::{
    BatchedMergeSettings, CheckCommand, PopulateConfig, Preset, TerminalCommand, UnsupportedCheck,
};
use crate::project_reference::ProjectReference;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct MaterializationSettings {
    #[serde(default, skip_serializing)]
    pub(super) seed_ignored: Option<bool>,
    #[serde(default, skip_serializing_if = "PopulateConfig::is_empty")]
    pub populate: PopulateConfig,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InstinctShadowConfig {
    #[serde(default)]
    pub model: InstinctShadowModel,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, Default)]
pub enum InstinctShadowModel {
    #[default]
    #[serde(rename = "bglab/instinct-c1-oQ4e")]
    Oq4e,
    #[serde(rename = "bglab/instinct-c1-oQ2.5e")]
    Oq2_5e,
}

impl InstinctShadowModel {
    pub fn id(self) -> &'static str {
        match self {
            Self::Oq4e => "bglab/instinct-c1-oQ4e",
            Self::Oq2_5e => "bglab/instinct-c1-oQ2.5e",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ProjectSettingsFile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instinct_shadow: Option<InstinctShadowConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search: Option<crate::settings::SearchSettings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup_commands: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub caches: ProjectCaches,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_commands: Option<Vec<TerminalCommand>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checks: Option<HashMap<String, CheckCommand>>,
    #[serde(skip)]
    pub unsupported_checks: BTreeMap<String, UnsupportedCheck>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extra_inputs: Option<HashMap<String, Vec<String>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub references: Option<Vec<ProjectReference>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub materialization: Option<MaterializationSettings>,
    #[serde(default, skip_serializing)]
    pub tier_defaults: Option<HashMap<String, String>>,
    #[serde(default, skip_serializing)]
    pub active_backend: Option<String>,
    #[serde(default, skip_serializing)]
    pub backends: Option<HashMap<String, HashMap<String, Preset>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<crate::allotment::ModelsOverlay>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_servers: Option<HashMap<String, cairn_packs::server_config::McpServerConfig>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contextual_packages: Option<ContextualPackagesConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pin_bumps: Option<BTreeMap<String, PinBumpSpec>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approved_commands: Option<BTreeMap<String, ApprovedCommandSpec>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub landing: Option<LandingSettings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previews: Option<PreviewSettings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scratch: Option<ScratchSettings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires: Option<Vec<cairn_common::executor_protocol::ProjectCapability>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_budgets: Option<CheckBudgets>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batched_merge: Option<BatchedMergeSettings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publish: Option<PublishSettings>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contribution: Option<ContributionSettings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_at: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiveAt {
    Merge,
    RunnerBoot,
}

impl LiveAt {
    pub const VALUES: &'static [&'static str] = &["merge", "runnerBoot"];

    pub fn parse(raw: Option<&str>) -> Result<Self, String> {
        match raw.map(str::trim) {
            None | Some("merge") => Ok(Self::Merge),
            Some("runnerBoot") => Ok(Self::RunnerBoot),
            Some(other) => Err(other.to_string()),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PublishSettings {
    #[serde(default)]
    pub live_targets: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub desktop: Option<DesktopPublishSettings>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DesktopPublishSettings {
    #[serde(default)]
    pub targets: BTreeMap<String, DesktopBuilder>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DesktopBuilder {
    Fleet,
    GithubActions,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CheckBudgets {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_wave_seconds: Option<std::num::NonZeroU64>,
}

impl CheckBudgets {
    pub fn review_wave_ms(&self) -> Option<u64> {
        self.review_wave_seconds
            .map(|seconds| seconds.get().saturating_mul(1_000))
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ScratchSettings {
    #[serde(
        default,
        rename = "ceilingMiB",
        skip_serializing_if = "Option::is_none"
    )]
    pub ceiling_mib: Option<u64>,
}

// WHY: matches the codec's per-pack cap, so any file that fits a transfer fits
// the scratch.
pub const DEFAULT_SCRATCH_CEILING_MIB: u64 = 512;

impl ScratchSettings {
    pub fn ceiling_bytes(settings: Option<&Self>) -> u64 {
        settings
            .and_then(|settings| settings.ceiling_mib)
            .unwrap_or(DEFAULT_SCRATCH_CEILING_MIB)
            .saturating_mul(1024 * 1024)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PinBumpSpec {
    pub pin: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub frozen: Vec<String>,
    pub checks: Vec<String>,
    pub platforms: Vec<String>,
}

impl PinBumpSpec {
    pub fn verdict_lanes(&self) -> Vec<(String, String)> {
        let mut platforms = self.platforms.clone();
        platforms.sort();
        platforms.dedup();
        self.checks
            .iter()
            .flat_map(|check| {
                platforms
                    .iter()
                    .map(move |platform| (check.clone(), platform.clone()))
            })
            .collect()
    }
}

impl ProjectSettingsFile {
    pub fn without_commands(mut self) -> Self {
        self.instinct_shadow = None;
        self.setup_commands = None;
        self.terminal_commands = None;
        self.checks = None;
        self.unsupported_checks.clear();
        self.pin_bumps = None;
        self.approved_commands = None;
        self.mcp_servers = None;
        if let Some(landing) = self.landing.as_mut() {
            landing.regenerate.clear();
        }
        self
    }

    pub fn legacy_active_backend(&self) -> Option<&str> {
        self.active_backend.as_deref()
    }

    pub fn populate_config(&self) -> PopulateConfig {
        self.materialization
            .as_ref()
            .map(|w| w.populate.clone())
            .unwrap_or_default()
    }
}

impl ProjectSettingsFile {
    pub fn has_tier_grid(&self) -> bool {
        self.tier_defaults.is_some() || self.active_backend.is_some() || self.backends.is_some()
    }
}

pub fn convert_project_tiers(
    file: &ProjectSettingsFile,
    workspace: &crate::settings::LegacyGrid,
    enabled: &[String],
) -> Option<(crate::allotment::ModelsOverlay, Vec<String>)> {
    if !file.has_tier_grid() {
        return None;
    }
    let mut project = workspace.clone();
    if let Some(backend) = file.legacy_active_backend() {
        project.tier_defaults =
            crate::legacy_presets::tier_defaults_from_single_backend(backend, &project.tiers);
    }
    if let Some(tier_defaults) = &file.tier_defaults {
        for (tier, backend) in tier_defaults {
            project.tier_defaults.insert(tier.clone(), backend.clone());
        }
    }
    if let Some(backends) = &file.backends {
        for (backend, cells) in backends {
            let entry = project.backends.entry(backend.clone()).or_default();
            for (tier, preset) in cells {
                entry.insert(tier.clone(), preset.clone());
            }
        }
    }
    let base = crate::allotment::convert_tiers(&workspace.as_tiers(), enabled, None);
    let target = crate::allotment::convert_tiers(&project.as_tiers(), enabled, None);
    let notes = target
        .notes
        .into_iter()
        .filter(|note| !base.notes.contains(note))
        .collect();
    Some((
        crate::allotment::ModelsOverlay::between(&base.models, &target.models),
        notes,
    ))
}
