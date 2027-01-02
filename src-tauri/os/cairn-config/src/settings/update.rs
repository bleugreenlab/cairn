use crate::models::{Settings, UpdateSettings};

use super::providers::{validate_enabled_providers, ProviderNames};
use super::schema::{
    clamp_compact_threshold, clamp_seed_budget_tokens, clamp_seed_eras, SettingsFile,
};
use super::workspace::{
    check_settings_revision, load_settings_file, merge_settings_keys, mutate_workspace_settings,
    settings_revision,
};

pub fn embedding_intent_revision(config_dir: &std::path::Path) -> Result<u64, String> {
    Ok(load_settings_file(config_dir)?
        .embedding_intent_revision
        .unwrap_or_default())
}

pub(super) const EMBEDDING_INTENT_REVISION_KEY: &str = "embeddingIntentRevision";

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

fn trimmed_model(value: Option<String>) -> Option<String> {
    value
        .map(|model| model.trim().to_string())
        .filter(|model| !model.is_empty())
}

pub(super) fn apply_settings_update(current: &mut Settings, input: UpdateSettings) {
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
