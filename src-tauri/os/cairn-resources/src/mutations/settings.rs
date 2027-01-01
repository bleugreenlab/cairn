use serde_json::Value;

use cairn_common::contract::mutation_spec;
use cairn_config::keybinds::KeySequence;
use cairn_core::config::settings;
use cairn_core::internal::callback::types::ChangeMode;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::UpdateSettings;
use cairn_uri::ResourceKind;

pub(crate) const PREF_KEYS: &[&str] = &[
    "maxThinkingTokens",
    "mergeType",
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
    "threadCompactThreshold",
    "seedBudgetTokens",
    "seedEras",
    "externalReplies",
    "models",
    "decisionModel",
    "imageModel",
    "speechModel",
    "embeddingModel",
    "openrouterRouting",
    "routeCallsViaOpenRouter",
    "privateDedicatedProcessCapacity",
    "updates",
];

pub(crate) fn direct_document_section(section: cairn_uri::SettingsSection) -> bool {
    let key = section.as_str();
    (PREF_KEYS.contains(&key) || SECTION_KEYS.contains(&key))
        && cairn_core::authorization::normalize::workspace_settings_write(
            cairn_core::authorization::WORKSPACE_ID,
            key,
        )
        .is_ok_and(|request| {
            matches!(
                cairn_core::authorization::policy::classify(&request.scope, false),
                cairn_common::authorization::AuthorityPolicy::Direct
            )
        })
}

const CONTROL_KEYS: &[&str] = &["expectedRevision"];

pub(crate) const SECTION_KEYS: &[&str] = &["keybinds"];

pub(super) async fn propose_draft(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
    draft: &cairn_common::blocking_append::SettingsPatchDraft<'_>,
    dry_run: bool,
) -> Result<Option<cairn_common::requests::FiledOperatorRequest>, String> {
    use cairn_core::operator_requests::settings_change::{propose, propose_for_project};
    let (section, payload) = (draft.section, draft.payload);
    match &draft.project {
        Some(project) => {
            propose_for_project(orch, request, project, section, payload, dry_run).await
        }
        None => propose(orch, request, section, payload, dry_run).await,
    }
}

pub(super) fn whole_document_draft_section(key: &str) -> Option<cairn_uri::SettingsSection> {
    cairn_uri::SettingsSection::parse(key).filter(|section| {
        let adapter = cairn_common::requests::SectionAdapter::from(*section);
        adapter.files_draft() && adapter != cairn_common::requests::SectionAdapter::Github
    })
}

pub(super) fn workspace_storage_draft(value: &Value) -> Result<Value, String> {
    let mut draft = value
        .as_object()
        .cloned()
        .ok_or("Expected a Backups draft object")?;
    if draft
        .get("wait")
        .is_some_and(|wait| wait != &serde_json::Value::Bool(false))
    {
        return Err(
            "To wait for a Backups proposal, write only to cairn://settings/storage".into(),
        );
    }
    draft.insert("wait".into(), false.into());
    Ok(Value::Object(draft))
}

const RETIRED_LEVELS: &str = "`models` no longer takes numeric levels: a band pool is `{id, name?, band: true}`, ranked by its order in `pools` (highest first), and a ladder entry is `{model, band?, options?}` naming its band pool. Read the current value at cairn://models/ladder. See docs/backends.md#model-selection";

pub(crate) fn retired_settings_key(key: &str) -> Option<String> {
    matches!(key, "tierDefaults" | "tiers" | "backends").then(|| {
        format!(
            "`{key}` was retired: the tier grid became model pools and a capability ladder. \
             Patch `models` instead; its current value is at cairn://models/ladder. See \
             docs/backends.md#model-selection"
        )
    })
}

fn validate_settings_keys<'a>(keys: impl Iterator<Item = &'a str>) -> Result<(), String> {
    let spec = mutation_spec(ResourceKind::Settings, ChangeMode::Patch);
    for key in keys {
        if key != "storage" && whole_document_draft_section(key).is_some() {
            return Err(format!("Propose {key} through the settings draft adapter"));
        }
        match key {
            "storage" => return Err("Propose Backups in a separate write to cairn://settings/storage".into()),
            "github" => {
                return Err(
                    "github is read-only via cairn://settings; connect/disconnect is UI-only"
                        .to_string(),
                )
            }
            "secretStore" => {
                return Err(
                    "secret store escrow and restore are desktop-only; cairn://settings shows only whether they are set up"
                        .to_string(),
                )
            }
            "systemPrompt" | "autoStartJobs" => {
                return Err(format!("'{key}' is deprecated and not writable"))
            }
            retired if retired_settings_key(retired).is_some() => {
                return Err(retired_settings_key(retired).unwrap_or_default())
            }
            other if CONTROL_KEYS.contains(&other) => {}
            other if spec.is_some_and(|spec| spec.accepts_key(other))
                && cairn_uri::SettingsSection::parse(other).is_some_and(direct_document_section) => {}
            other => {
                return Err(format!(
                    "unknown settings key '{other}'. Accepted: {}, {}",
                    PREF_KEYS.join(", "),
                    SECTION_KEYS.join(", ")
                ))
            }
        }
    }
    Ok(())
}

fn require_str(obj: &Value, key: &str) -> Result<String, String> {
    obj.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .ok_or_else(|| format!("'{key}' is required and must be a non-empty string"))
}

fn array<'a>(value: &'a Value, key: &str) -> Result<Vec<&'a Value>, String> {
    match value.get(key) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(items)) => Ok(items.iter().collect()),
        Some(_) => Err(format!("'{key}' must be an array")),
    }
}

fn string_array(value: &Value, key: &str) -> Result<Vec<String>, String> {
    array(value, key)?
        .into_iter()
        .map(|item| {
            item.as_str()
                .map(str::to_string)
                .ok_or_else(|| format!("'{key}' entries must be strings"))
        })
        .collect()
}

fn settings_object(payload: &Value) -> Result<&serde_json::Map<String, Value>, String> {
    payload
        .as_object()
        .ok_or_else(|| "payload must be an object of settings sections".to_string())
}

pub(super) fn expected_revision(
    obj: &serde_json::Map<String, Value>,
) -> Result<Option<String>, String> {
    serde_json::from_value(obj.get("expectedRevision").cloned().unwrap_or(Value::Null))
        .map_err(|error| format!("invalid expectedRevision: {error}"))
}

fn settings_patch_preflight(orch: &Orchestrator, payload: &Value) -> Result<(), String> {
    let obj = settings_object(payload)?;
    let expected_revision = expected_revision(obj)?;
    write_settings_sections(orch, obj, payload, expected_revision.as_deref(), true).map(drop)
}

pub(super) async fn apply_settings_patch(
    orch: &Orchestrator,
    payload: &Value,
    dry_run: bool,
) -> Result<String, String> {
    let obj = settings_object(payload)?;
    let expected_revision = expected_revision(obj)?;

    validate_settings_keys(obj.keys().map(String::as_str))?;
    if !dry_run {
        settings_patch_preflight(orch, payload)?;
    }

    orch.with_embedding_settings_fence(!dry_run && obj.contains_key("embeddingModel"), || {
        write_settings_sections(orch, obj, payload, expected_revision.as_deref(), dry_run)
    })
    .await
}

fn write_settings_sections(
    orch: &Orchestrator,
    obj: &serde_json::Map<String, Value>,
    payload: &Value,
    expected_revision: Option<&str>,
    dry_run: bool,
) -> Result<String, String> {
    // WHY: the revision check and every YAML section write share one lock; a separate preflight
    // then an unconditional save would lose a concurrent whole-key write.
    settings::with_settings_revision(&orch.config_dir, expected_revision, || {
        let mut summary: Vec<String> = Vec::new();

        if let Some(models) = obj.get("models") {
            if cairn_config::allotment::holds_retired_levels(models) {
                return Err(RETIRED_LEVELS.to_string());
            }
        }
        let has_preferences = PREF_KEYS.iter().any(|key| obj.contains_key(*key));
        if has_preferences {
            let update: UpdateSettings = serde_json::from_value(payload.clone())
                .map_err(|error| format!("invalid settings preferences: {error}"))?;
            if !dry_run {
                orch.update_settings_under_fence(update)?;
            }
            summary.push("app preferences".to_string());
        }

        if let Some(section) = obj.get("keybinds") {
            let mut count = 0;
            let mut candidate = orch.get_keybinds();
            for item in array(section, "set")? {
                let action = require_str(item, "action")?;
                let sequence: KeySequence = match item.get("sequence") {
                    None | Some(Value::Null) => Vec::new(),
                    Some(value) => serde_json::from_value(value.clone())
                        .map_err(|error| format!("invalid key sequence: {error}"))?,
                };
                candidate.set_keybind(&action, sequence)?;
                count += 1;
            }
            for action in string_array(section, "reset")? {
                candidate.remove_keybind(&action)?;
                count += 1;
            }
            if section
                .get("resetAll")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                candidate.reset();
                count += 1;
            }
            if !dry_run {
                orch.save_keybinds(&candidate)?;
            }
            summary.push(format!("keybinds ({count} op(s))"));
        }

        if summary.is_empty() {
            return Err("payload contained no recognized settings sections".to_string());
        }

        let verb = if dry_run { "Would update" } else { "Updated" };
        Ok(format!("{verb} workspace settings: {}", summary.join("; ")))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routing_lists_and_contract_declare_the_same_keys() {
        let spec = mutation_spec(ResourceKind::Settings, ChangeMode::Patch)
            .expect("cairn://settings supports patch");
        let declared: std::collections::BTreeSet<&str> = spec
            .required
            .iter()
            .chain(spec.optional.iter())
            .map(|key| key.key)
            .collect();
        let routed: std::collections::BTreeSet<&str> = PREF_KEYS
            .iter()
            .chain(SECTION_KEYS.iter())
            .chain(CONTROL_KEYS.iter())
            .copied()
            .chain(
                cairn_uri::SettingsSection::ALL
                    .into_iter()
                    .filter(|section| whole_document_draft_section(section.as_str()).is_some())
                    .map(|section| section.as_str()),
            )
            .collect();
        assert_eq!(
            declared, routed,
            "cairn://settings patch contract and its routing lists disagree"
        );
    }

    #[test]
    fn every_settings_patch_key_has_a_section_and_authority_classification() {
        use cairn_core::authorization::policy::settings_section_is_classified;

        let spec = mutation_spec(ResourceKind::Settings, ChangeMode::Patch)
            .expect("cairn://settings supports patch");
        let unclassified: Vec<_> = spec
            .required
            .iter()
            .chain(spec.optional.iter())
            .flat_map(|key| std::iter::once(key.key).chain(key.aliases.iter().copied()))
            .filter(|key| {
                !CONTROL_KEYS.contains(key)
                    && (cairn_uri::SettingsSection::parse(key).is_none()
                        || !settings_section_is_classified(key))
            })
            .collect();
        assert!(
            unclassified.is_empty(),
            "cairn://settings patch keys without a section URI or policy: {unclassified:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stale_revision_refuses_preferences_and_independent_sections() {
        let orch = crate::test_support::bare_orchestrator().await;
        let first = orch.get_settings();
        let saved = orch
            .update_settings(UpdateSettings {
                orphan_cleanup_days: Some(first.orphan_cleanup_days + 1),
                expected_revision: Some(first.revision.clone()),
                ..Default::default()
            })
            .unwrap();
        let settings_path = settings::get_settings_path(&orch.config_dir);
        let before = std::fs::read(&settings_path).unwrap();
        let keybinds_path = orch.config_dir.join("keybinds.json");
        let keybinds_before = std::fs::read(&keybinds_path).ok();
        for payload in [
            serde_json::json!({
                "expectedRevision": first.revision,
                "orphanCleanupDays": first.orphan_cleanup_days + 2,
                "keybinds": {"resetAll": true}
            }),
            serde_json::json!({
                "expectedRevision": first.revision,
                "keybinds": {"resetAll": true}
            }),
        ] {
            apply_settings_patch(&orch, &payload, false)
                .await
                .unwrap_err();
            assert_eq!(std::fs::read(&settings_path).unwrap(), before);
            assert_eq!(std::fs::read(&keybinds_path).ok(), keybinds_before);
        }
        apply_settings_patch(
            &orch,
            &serde_json::json!({
                "expectedRevision": saved.revision,
                "orphanCleanupDays": first.orphan_cleanup_days + 2,
                "keybinds": {"resetAll": true}
            }),
            false,
        )
        .await
        .unwrap();
        assert_eq!(
            orch.get_settings().orphan_cleanup_days,
            first.orphan_cleanup_days + 2
        );
        assert!(keybinds_path.exists());
    }

    #[test]
    fn pref_keys_is_superset_of_uri_writable_update_settings_fields() {
        const DEPRECATED: &[&str] = &["systemPrompt", "autoStartJobs"];
        let serialized = serde_json::to_value(UpdateSettings::default())
            .expect("UpdateSettings serializes to JSON");
        let fields = serialized
            .as_object()
            .expect("UpdateSettings serializes to an object");
        for key in fields.keys() {
            if DEPRECATED.contains(&key.as_str())
                || CONTROL_KEYS.contains(&key.as_str())
                || cairn_uri::SettingsSection::parse(key)
                    .is_some_and(cairn_common::requests::owned_settings_draft)
            {
                continue;
            }
            assert!(
                PREF_KEYS.contains(&key.as_str()),
                "UpdateSettings field '{key}' is URI-writable but missing from \
                 PREF_KEYS; add it to the allowlist in \
                 resources/mutations/settings.rs so cairn://settings accepts it"
            );
        }
    }
}
