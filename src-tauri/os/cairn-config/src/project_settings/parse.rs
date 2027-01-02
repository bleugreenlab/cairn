use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Mutex, OnceLock};

use super::approved_commands::{validate_approved_commands, ApprovedCommandSpec};
use super::caches::{validate_project_caches, ProjectCaches};
use super::checks::{validate_check_cadence, validate_check_cross_targets};
use super::contribution::{ContributionSettings, CONTRIBUTION_CHECK_PREFIX};
use super::landing::LandingSettings;
use super::previews::PreviewSettings;
use super::schema::{
    CheckBudgets, InstinctShadowConfig, MaterializationSettings, PinBumpSpec, ProjectSettingsFile,
    PublishSettings, ScratchSettings,
};
use crate::contextual_packages::ContextualPackagesConfig;
use crate::models::{
    read_declared_check, BatchedMergeSettings, CheckVocabulary, DeclaredCheck, Preset,
    TerminalCommand, UnsupportedCheck,
};
use crate::project_reference::ProjectReference;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LegacyProjectSettingsFile {
    #[serde(default)]
    search: Option<crate::settings::SearchSettings>,
    #[serde(default)]
    ci_commands: Option<Vec<String>>,
    #[serde(default)]
    setup_commands: Option<Vec<String>>,
    #[serde(default)]
    caches: ProjectCaches,
    #[serde(default)]
    copy_files: Option<Vec<String>>,
    #[serde(default)]
    terminal_commands: Option<Vec<LegacyTerminalCommand>>,
    #[serde(default)]
    checks: Option<BTreeMap<String, serde_yaml::Value>>,
    #[serde(default)]
    instinct_shadow: Option<InstinctShadowConfig>,
    #[serde(default)]
    extra_inputs: Option<HashMap<String, Vec<String>>>,
    #[serde(default)]
    default_branch: Option<String>,
    #[serde(default)]
    references: Option<Vec<ProjectReference>>,
    #[serde(default)]
    materialization: Option<MaterializationSettings>,
    #[serde(default)]
    tier_defaults: Option<HashMap<String, String>>,
    #[serde(default)]
    active_backend: Option<String>,
    #[serde(default)]
    backends: Option<HashMap<String, HashMap<String, Preset>>>,
    #[serde(default)]
    models: Option<crate::allotment::ModelsOverlay>,
    #[serde(default)]
    mcp_servers: Option<HashMap<String, cairn_packs::server_config::McpServerConfig>>,
    #[serde(default)]
    contextual_packages: Option<ContextualPackagesConfig>,
    #[serde(default)]
    landing: Option<LandingSettings>,
    #[serde(default)]
    previews: Option<PreviewSettings>,
    #[serde(default)]
    pin_bumps: Option<BTreeMap<String, PinBumpSpec>>,
    #[serde(default)]
    approved_commands: Option<BTreeMap<String, ApprovedCommandSpec>>,
    #[serde(default)]
    scratch: Option<ScratchSettings>,
    #[serde(default)]
    requires: Option<Vec<cairn_common::executor_protocol::ProjectCapability>>,
    #[serde(default)]
    check_budgets: Option<CheckBudgets>,
    #[serde(default)]
    batched_merge: Option<BatchedMergeSettings>,
    #[serde(default)]
    publish: Option<PublishSettings>,
    #[serde(default)]
    contribution: Option<ContributionSettings>,
    #[serde(default)]
    live_at: Option<serde_yaml::Value>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LegacyTerminalCommand {
    name: String,
    command: String,
    #[serde(default)]
    persistent: bool,
}

pub fn parse_project_settings(content: &str) -> Result<(ProjectSettingsFile, bool), String> {
    let parsed = parse_project_settings_under(content, &CheckVocabulary::this_build())?;
    note_unsupported_checks(&parsed.0.unsupported_checks);
    Ok(parsed)
}

pub(super) fn parse_project_settings_under(
    content: &str,
    vocabulary: &CheckVocabulary,
) -> Result<(ProjectSettingsFile, bool), String> {
    let legacy: LegacyProjectSettingsFile = serde_yaml::from_str(content)
        .map_err(|e| format!("Failed to parse project config file: {}", e))?;

    let has_ci_commands = legacy.ci_commands.is_some();
    let has_copy_files = legacy.copy_files.is_some();
    if let Some(ref files) = legacy.copy_files {
        log::warn!(
            "Removing deprecated copyFiles from project config: {:?}. \
             Use materialization.populate.copy patterns instead.",
            files
        );
    }
    let has_persistent = legacy
        .terminal_commands
        .as_ref()
        .map(|cmds| cmds.iter().any(|c| c.persistent))
        .unwrap_or(false);
    let has_legacy_seed_ignored = legacy
        .materialization
        .as_ref()
        .and_then(|w| w.seed_ignored)
        .is_some();
    let needs_migration =
        has_ci_commands || has_copy_files || has_persistent || has_legacy_seed_ignored;

    let mut checks = None;
    let mut unsupported_checks = BTreeMap::new();
    if let Some(declared) = legacy.checks {
        let mut supported = HashMap::with_capacity(declared.len());
        for (name, entry) in declared {
            let refused = |error: &dyn std::fmt::Display| {
                format!("Failed to parse project config file: checks.{name}: {error}")
            };
            if name.starts_with(CONTRIBUTION_CHECK_PREFIX) {
                return Err(refused(
                    &"the contribution: prefix is reserved for contribution checks",
                ));
            }
            match read_declared_check(entry, vocabulary) {
                Ok(DeclaredCheck::Supported(check)) => {
                    validate_check_cadence(&check).map_err(|error| refused(&error))?;
                    validate_check_cross_targets(&check).map_err(|error| refused(&error))?;
                    supported.insert(name, *check);
                }
                Ok(DeclaredCheck::Unsupported(unsupported)) => {
                    unsupported_checks.insert(name, unsupported);
                }
                Err(error) => return Err(refused(&error)),
            }
        }
        checks = Some(supported);
    }

    let mut settings = ProjectSettingsFile {
        search: legacy.search,
        instinct_shadow: legacy.instinct_shadow,
        setup_commands: legacy.setup_commands,
        caches: legacy.caches,
        terminal_commands: legacy.terminal_commands.map(|cmds| {
            cmds.into_iter()
                .map(|c| TerminalCommand {
                    name: c.name,
                    command: c.command,
                })
                .collect()
        }),
        checks,
        unsupported_checks,
        extra_inputs: legacy.extra_inputs,
        default_branch: legacy.default_branch,
        references: legacy.references,
        materialization: legacy.materialization,
        tier_defaults: legacy.tier_defaults,
        active_backend: legacy.active_backend,
        backends: legacy.backends,
        models: legacy.models,
        mcp_servers: legacy.mcp_servers,
        contextual_packages: legacy.contextual_packages,
        landing: legacy.landing,
        previews: legacy.previews,
        pin_bumps: legacy.pin_bumps,
        approved_commands: legacy.approved_commands,
        scratch: legacy.scratch,
        requires: legacy.requires,
        check_budgets: legacy.check_budgets,
        batched_merge: legacy.batched_merge,
        publish: legacy.publish,
        contribution: legacy.contribution,
        live_at: legacy.live_at.map(|value| match value {
            serde_yaml::Value::String(text) => text,
            other => serde_yaml::to_string(&other)
                .map(|text| text.trim().to_string())
                .unwrap_or_else(|_| format!("{other:?}")),
        }),
    };

    validate_project_caches(&settings.caches)?;
    if let Some(previews) = &settings.previews {
        previews.required.validate()?;
    }
    if let Some(policy) = &mut settings.contextual_packages {
        policy.normalize()?;
    }
    if let Some(landing) = &settings.landing {
        for (index, rule) in landing.regenerate.iter().enumerate() {
            rule.validate()
                .and_then(|()| rule.validate_placement(settings.checks.as_ref()))
                .map_err(|error| {
                    format!(
                        "Failed to parse project config file: landing.regenerate[{index}]: {error}"
                    )
                })?;
        }
    }
    if let Some(commands) = &settings.approved_commands {
        validate_approved_commands(commands)
            .map_err(|error| format!("Failed to parse project config file: {error}"))?;
    }
    if let Some(contribution) = &settings.contribution {
        contribution.validate().map_err(|error| {
            format!("Failed to parse project config file: contribution.{error}")
        })?;
    }

    Ok((settings, needs_migration))
}

fn note_unsupported_checks(unsupported: &BTreeMap<String, UnsupportedCheck>) {
    static NOTED: OnceLock<Mutex<std::collections::HashSet<String>>> = OnceLock::new();
    if unsupported.is_empty() {
        return;
    }
    let mut noted = NOTED
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for (name, check) in unsupported {
        if noted.insert(format!("{name}\0{}\0{}", check.field, check.value)) {
            log::warn!(
                "project config: check `{name}` is skipped: {}",
                check.notice
            );
        }
    }
}
