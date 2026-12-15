//! `write cairn://settings` patch over the workspace-global settings document.
//!
//! One patch payload carries any mix of sections; each present key routes to the
//! existing cairn-core store the Settings UI uses. Out-of-worktree (`~/.cairn`),
//! so a workspace settings write is gated by the worktree fence (raised in the
//! change handler before this runs, exactly like a workspace `cairn://mcp`
//! write). GitHub is read-only and OAuth account-add stays UI-only.

use serde_json::Value;

use cairn_common::authorization::AuthorityRequest;
use cairn_common::contract::mutation_spec;
use cairn_core::config::build_services::BuildServiceConfig;
use cairn_core::config::keybinds::KeySequence;
use cairn_core::config::settings;
use cairn_core::credentials::{ApiProvider, ProviderAuth};
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::served_api;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::UpdateSettings;
use cairn_uri::ResourceKind;
use cairn_uri::{parse_uri, CairnResource};

/// Scalar/app-pref + backend keys that route to `orch.update_settings`.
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
    "enabledProviders",
    "decisionModel",
    "imageModel",
    "speechModel",
    "embeddingModel",
    "defaultRecipe",
    "openrouterRouting",
    "agyPlanChoice",
    "routeCallsViaOpenRouter",
    "privateDedicatedProcessCapacity",
    "channels",
    "updates",
];

/// Request metadata, not persisted preferences or authorization scopes.
const CONTROL_KEYS: &[&str] = &["expectedRevision"];

/// Section objects that route to dedicated stores.
pub(crate) const SECTION_KEYS: &[&str] = &[
    "gitIdentities",
    "accounts",
    "keybinds",
    "buildServices",
    "inference",
    "servedApi",
];

/// True when `item` is a `cairn://settings` patch.
pub(crate) fn is_workspace_settings_mutation(item: &ChangeItem) -> bool {
    item.mode == ChangeMode::Patch
        && matches!(parse_uri(&item.target), Some(CairnResource::Settings))
}

/// The authority scopes a `cairn://settings` patch normalizes to — one per
/// section the payload actually touches.
///
/// A patch is not one scope: writing `keybinds` and `backends` in the same call
/// changes two different things, one of which is a capability and one of which
/// is a preference. Naming them separately is what lets the operator approve
/// exactly the section that matters instead of a whole undifferentiated
/// "settings write".
pub(crate) fn workspace_settings_authority(
    orch: &Orchestrator,
    item: &ChangeItem,
) -> Vec<Result<AuthorityRequest, String>> {
    if !is_workspace_settings_mutation(item) {
        return Vec::new();
    }
    let Some(payload) = item.payload.as_ref() else {
        return Vec::new();
    };
    let Some(sections) = payload.as_object() else {
        return Vec::new();
    };
    // A patch this surface will reject is not a boundary to approve. Checking
    // first means a typo'd key, a malformed section or a stale revision is
    // refused outright instead of raising an authority card the operator must
    // answer before dispatch rejects the write anyway.
    if let Err(error) = validate_settings_keys(sections.keys().map(String::as_str))
        .and_then(|()| settings_patch_preflight(orch, payload))
    {
        return vec![Err(error)];
    }
    sections
        .iter()
        .filter(|(section, _)| !CONTROL_KEYS.contains(&section.as_str()))
        .map(|(section, value)| settings_section_request(section, value).map_err(|error| error.0))
        .collect()
}

/// The request one section of a patch normalizes to, naming the value written
/// as its act. The gate and the pre-persist re-check both derive it here from
/// the same payload, so a Once grant minted at the gate is spent only by this
/// value.
fn settings_section_request(
    section: &str,
    value: &Value,
) -> Result<AuthorityRequest, cairn_core::authorization::normalize::UnnameableTarget> {
    cairn_core::authorization::normalize::workspace_settings_section_write(
        cairn_core::authorization::WORKSPACE_ID,
        section,
        value,
    )
}

/// The refusal for a `models` patch in the numeric shape bands replaced.
/// Reading such a value would convert it against its own mins, which is not
/// what a writer naming levels means now that a band is a set.
const RETIRED_LEVELS: &str = "`models` no longer takes numeric levels: a band pool is `{id, name?, band: true}`, ranked by its order in `pools` (highest first), and a ladder entry is `{model, band?, options?}` naming its band pool. Read the current value at cairn://models/ladder. See docs/backends.md#model-selection";

/// The refusal for a key of the tier grid that `models` replaced.
pub(crate) fn retired_settings_key(key: &str) -> Option<String> {
    matches!(key, "tierDefaults" | "tiers" | "backends").then(|| {
        format!(
            "`{key}` was retired: the tier grid became model pools and a capability ladder. \
             Patch `models` instead; its current value is at cairn://models/ladder. See \
             docs/backends.md#model-selection"
        )
    })
}

/// Reject out-of-scope settings keys before the authority gate raises a card for
/// a write that cannot land anyway.
///
/// The accepted set is the contract's, not a second list: the write gate rejects
/// undeclared keys for every resource, and this consults the same `MutationSpec`
/// so the two cannot disagree. What it adds is a reason for the keys that are
/// *recognizable but deliberately unwritable*, where "not in the accepted list"
/// would be a weaker answer than saying why.
fn validate_settings_keys<'a>(keys: impl Iterator<Item = &'a str>) -> Result<(), String> {
    let spec = mutation_spec(ResourceKind::Settings, ChangeMode::Patch);
    for key in keys {
        match key {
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
            other if spec.is_some_and(|spec| spec.accepts_key(other)) => {}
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

/// Authorize every section a patch touches, immediately before it applies.
///
/// Sections that policy calls ordinary preferences resolve to `Direct` and cost
/// nothing here — no grant query, no journal row — so a keybind change stays as
/// cheap as it was.
async fn authorize_settings_sections<'a>(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    sections: impl Iterator<Item = (&'a String, &'a Value)>,
) -> Result<(), String> {
    let requests = sections
        .filter(|(section, _)| !CONTROL_KEYS.contains(&section.as_str()))
        .map(|(section, value)| {
            settings_section_request(section, value)
                .map_err(|error| format!("Refused: {}", error.0))
        })
        .collect::<Result<Vec<_>, String>>()?;

    // Skip actor resolution entirely when nothing here is a boundary, so an
    // ordinary preference write never touches the authorization tables.
    if requests.iter().all(|authority| {
        matches!(
            cairn_core::authorization::policy::classify(&authority.scope, false),
            cairn_common::authorization::AuthorityPolicy::Direct
        )
    }) {
        return Ok(());
    }

    let Some(actor) = cairn_core::authorization::resolve_actor(orch, request).await else {
        return Err(
            "Denied: changing capability-bearing workspace settings requires an authenticated \
             run to authorize"
                .to_string(),
        );
    };
    for authority in requests {
        let decision = cairn_core::authorization::authorize(&actor, &authority).await?;
        if !decision.is_allowed() {
            return Err(cairn_core::authorization::refusal_message(
                &authority,
                decision.reason().unwrap_or(
                    cairn_common::authorization::AuthorityReason::WorkspaceSettingsCapability,
                ),
            ));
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

fn opt_str(obj: &Value, key: &str) -> Option<String> {
    obj.get(key).and_then(Value::as_str).map(str::to_string)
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

fn parse_provider(value: &str) -> Result<ApiProvider, String> {
    serde_json::from_value(Value::String(value.to_string())).map_err(|_| {
        format!(
            "unknown provider '{value}'; expected anthropic|openai|google|openrouter|opencode|ollama|github"
        )
    })
}

fn parse_auth(auth_type: &str, auth_value: Option<String>) -> Result<ProviderAuth, String> {
    match auth_type {
        "api_key" => Ok(ProviderAuth::ApiKey {
            value: auth_value.ok_or("authValue is required for authType=api_key")?,
        }),
        "oauth_token" => Ok(ProviderAuth::OAuthToken {
            value: auth_value.ok_or("authValue is required for authType=oauth_token")?,
        }),
        "base_url" => ProviderAuth::base_url(
            &auth_value.ok_or("authValue is required for authType=base_url")?,
        ),
        "claude_profile" => Ok(ProviderAuth::ClaudeProfile { oauth: None }),
        other => Err(format!(
            "unknown authType '{other}'; expected api_key|oauth_token|base_url|claude_profile (OAuth browser add stays UI-only)"
        )),
    }
}

fn parse_inference(section: &Value) -> Result<cairn_config::inference::InferenceSettings, String> {
    if section.get("bginf").is_some() {
        return Err(
            "inference.bginf retired with bginf: the section takes only `profiles`, and writing it without `bginf` drops the link"
                .into(),
        );
    }
    let inference: cairn_config::inference::InferenceSettings = match section {
        Value::Null => Default::default(),
        other => serde_json::from_value(other.clone())
            .map_err(|error| format!("invalid inference settings: {error}"))?,
    };
    inference.validate()?;
    Ok(inference)
}

fn parse_served_api(
    section: &Value,
) -> Result<cairn_config::served_api::ServedApiSettings, String> {
    let served: cairn_config::served_api::ServedApiSettings = match section {
        Value::Null => Default::default(),
        other => serde_json::from_value(other.clone())
            .map_err(|error| format!("invalid servedApi settings: {error}"))?,
    };
    served.validate()?;
    Ok(served)
}

/// What a `servedApi` write does to the listener, which follows the section
/// at once unless the orch's `--served-api-listen` flag holds it.
fn served_api_summary(
    served: &cairn_config::served_api::ServedApiSettings,
    flag: Option<&str>,
) -> String {
    let wanted = match &served.bind {
        Some(bind) => format!("served API on {bind}"),
        None => "served API off".to_string(),
    };
    match flag {
        Some(flag) => format!(
            "{wanted} (the orch's --served-api-listen holds the listener on {flag} while it runs)"
        ),
        None => wanted,
    }
}

fn settings_object(payload: &Value) -> Result<&serde_json::Map<String, Value>, String> {
    payload
        .as_object()
        .ok_or_else(|| "payload must be an object of settings sections".to_string())
}

fn expected_revision(obj: &serde_json::Map<String, Value>) -> Result<Option<String>, String> {
    serde_json::from_value(obj.get("expectedRevision").cloned().unwrap_or(Value::Null))
        .map_err(|error| format!("invalid expectedRevision: {error}"))
}

/// Whether a settings patch would land, checked without writing anything:
/// every section parsed and validated, and the revision compared, as the
/// write itself does them. Preparation asks it before any card and dispatch
/// before any grant is consumed, so neither a malformed section nor a stale
/// revision spends an approval.
fn settings_patch_preflight(orch: &Orchestrator, payload: &Value) -> Result<(), String> {
    let obj = settings_object(payload)?;
    let expected_revision = expected_revision(obj)?;
    write_settings_sections(orch, obj, payload, expected_revision.as_deref(), true)
        .0
        .map(drop)
}

pub(super) async fn apply_settings_patch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &Value,
    dry_run: bool,
) -> Result<String, String> {
    let obj = settings_object(payload)?;
    let expected_revision = expected_revision(obj)?;

    // The final authorization check, immediately before anything persists. The
    // write handler's gate decided whether to prompt; this decides whether THIS
    // write may land, re-matching against live grants and atomically consuming a
    // once-grant. Every section is checked, so a patch mixing a preference with
    // a capability cannot smuggle the capability through on the preference's
    // back. What could refuse the write is asked first, so a refusal never
    // follows a consumed grant; the write checks it all again under the lock.
    if !dry_run {
        settings_patch_preflight(orch, payload)?;
        authorize_settings_sections(orch, request, obj.iter()).await?;
    }

    let (result, needs_ready) =
        write_settings_sections(orch, obj, payload, expected_revision.as_deref(), dry_run);
    if needs_ready && !dry_run {
        orch.ensure_build_services_ready();
    }
    result
}

/// Every section of a settings patch, checked and, unless `dry_run`, written,
/// under the settings revision lock. The second value says whether a build
/// service was enabled, which wants readying even when a later section fails.
fn write_settings_sections(
    orch: &Orchestrator,
    obj: &serde_json::Map<String, Value>,
    payload: &Value,
    expected_revision: Option<&str>,
    dry_run: bool,
) -> (Result<String, String>, bool) {
    // Keep the revision check and every YAML section write inside one lock.
    // Dedicated stores still retain their own persistence/rollback semantics.
    let mut needs_ready = false;
    let result = settings::with_settings_revision(&orch.config_dir, expected_revision, || {
        let mut summary: Vec<String> = Vec::new();

        // Compare under the same lock that applies preferences, before any other
        // store is touched. A separate preflight followed by an unconditional save
        // would still allow a concurrent whole-key write to be lost.
        if let Some(models) = obj.get("models") {
            if cairn_config::allotment::holds_retired_levels(models) {
                return Err(RETIRED_LEVELS.to_string());
            }
        }
        let has_preferences = PREF_KEYS.iter().any(|key| obj.contains_key(*key));
        if has_preferences {
            // UpdateSettings ignores unknown keys, so the section objects pass through
            // harmlessly; only the DTO fields are read.
            let update: UpdateSettings = serde_json::from_value(payload.clone())
                .map_err(|error| format!("invalid settings preferences: {error}"))?;
            if !dry_run {
                orch.update_settings(update)?;
            }
            summary.push("app preferences".to_string());
        }

        // --- Git identities ---
        if let Some(section) = obj.get("gitIdentities") {
            let mut count = 0;
            for item in array(section, "add")? {
                let label = require_str(item, "label")?;
                let name = require_str(item, "name")?;
                let email = require_str(item, "email")?;
                if !dry_run {
                    orch.add_git_identity(label, name, email)?;
                }
                count += 1;
            }
            for item in array(section, "update")? {
                let id = require_str(item, "id")?;
                if !dry_run {
                    orch.update_git_identity(
                        &id,
                        opt_str(item, "label"),
                        opt_str(item, "name"),
                        opt_str(item, "email"),
                    )?;
                }
                count += 1;
            }
            for id in string_array(section, "remove")? {
                if !dry_run {
                    orch.remove_git_identity(&id)?;
                }
                count += 1;
            }
            let order = string_array(section, "order")?;
            if !order.is_empty() {
                if !dry_run {
                    orch.reorder_git_identities(&order)?;
                }
                count += 1;
            }
            summary.push(format!("git identities ({count} op(s))"));
        }

        // --- Provider accounts (non-interactive auth only) ---
        if let Some(section) = obj.get("accounts") {
            let mut count = 0;
            for item in array(section, "add")? {
                let provider = parse_provider(&require_str(item, "provider")?)?;
                let label = require_str(item, "label")?;
                let auth_type = require_str(item, "authType")?;
                let auth = parse_auth(&auth_type, opt_str(item, "authValue"))?;
                if !dry_run {
                    orch.add_account(provider, label, auth, None)?;
                }
                count += 1;
            }
            for item in array(section, "update")? {
                let id = require_str(item, "id")?;
                if !dry_run {
                    orch.update_account(&id, opt_str(item, "label"))?;
                }
                count += 1;
            }
            for id in string_array(section, "remove")? {
                if !dry_run {
                    orch.remove_account(&id)?;
                }
                count += 1;
            }
            if let Some(order) = section.get("order").filter(|v| !v.is_null()) {
                let provider = parse_provider(&require_str(order, "provider")?)?;
                let ids = string_array(order, "ids")?;
                if !dry_run {
                    orch.reorder_accounts(provider, &ids)?;
                }
                count += 1;
            }
            summary.push(format!("accounts ({count} op(s))"));
        }

        // --- Keybinds ---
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

        // --- Build services ---
        if let Some(section) = obj.get("buildServices") {
            let mut count = 0;
            for item in array(section, "upsert")? {
                let name = require_str(item, "name")?;
                let config_value = item
                    .get("config")
                    .ok_or("buildServices.upsert entries require a 'config' object")?;
                let config: BuildServiceConfig = serde_json::from_value(config_value.clone())
                    .map_err(|error| format!("invalid build service config: {error}"))?;
                if !dry_run {
                    settings::upsert_build_service(&orch.config_dir, &name, &config)?;
                }
                needs_ready = needs_ready || config.enabled;
                count += 1;
            }
            for item in array(section, "setEnabled")? {
                let name = require_str(item, "name")?;
                let enabled = item
                    .get("enabled")
                    .and_then(Value::as_bool)
                    .ok_or("buildServices.setEnabled entries require a boolean 'enabled'")?;
                if !dry_run {
                    settings::set_build_service_enabled(&orch.config_dir, &name, enabled)?;
                }
                needs_ready = needs_ready || enabled;
                count += 1;
            }
            for name in string_array(section, "remove")? {
                if !dry_run {
                    settings::delete_build_service(&orch.config_dir, &name)?;
                }
                count += 1;
            }
            summary.push(format!("build services ({count} op(s))"));
        }

        // --- Inference profile declarations (replaces the section) ---
        if let Some(section) = obj.get("inference") {
            let inference = parse_inference(section)?;
            let dropped_link = settings::load_inference(&orch.config_dir).retired_bginf_link;
            if !dry_run {
                settings::set_inference(&orch.config_dir, &inference)?;
            }
            let link = if dropped_link {
                "inference (the retired bginf link dropped)"
            } else {
                "inference"
            };
            summary.push(if inference.profiles.is_empty() {
                format!("{link}; no profile declarations")
            } else {
                format!(
                    "{link}; profiles declared: {}",
                    inference
                        .profiles
                        .keys()
                        .map(String::as_str)
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            });
        }

        // --- Served API listener (replaces the section; the listener follows) ---
        if let Some(section) = obj.get("servedApi") {
            let served = parse_served_api(section)?;
            if !dry_run {
                served_api::listener::write_settings(&orch.config_dir, &served)?;
            }
            let listener = served_api_summary(&served, served_api::listener::flag().as_deref());
            summary.push(format!(
                "{listener}; load wait {}s",
                served.load_wait().as_secs()
            ));
        }

        if summary.is_empty() {
            return Err("payload contained no recognized settings sections".to_string());
        }

        let verb = if dry_run { "Would update" } else { "Updated" };
        Ok(format!("{verb} workspace settings: {}", summary.join("; ")))
    });
    (result, needs_ready)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::internal::callback::types::ChangeItem;

    fn validate(keys: &[&str]) -> Result<(), String> {
        validate_settings_keys(keys.iter().copied())
    }

    /// The routing lists and the contract must name the same keys. The contract
    /// decides what the write gate lets through; these lists decide where an
    /// accepted key is then stored. A key in one but not the other is either a
    /// key that gates in and routes nowhere, or a key that routes but can never
    /// arrive — both are the silent-drop class this surface exists to prevent.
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
            .collect();
        assert_eq!(
            declared, routed,
            "cairn://settings patch contract and its routing lists disagree"
        );
    }

    #[test]
    fn every_settings_patch_key_has_an_authority_classification() {
        use cairn_core::authorization::policy::settings_section_is_classified;

        let spec = mutation_spec(ResourceKind::Settings, ChangeMode::Patch)
            .expect("cairn://settings supports patch");
        let unclassified: Vec<_> = spec
            .required
            .iter()
            .chain(spec.optional.iter())
            .flat_map(|key| std::iter::once(key.key).chain(key.aliases.iter().copied()))
            .filter(|key| !CONTROL_KEYS.contains(key) && !settings_section_is_classified(key))
            .collect();
        assert!(
            unclassified.is_empty(),
            "unclassified cairn://settings patch keys: {unclassified:?}"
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
        let request: McpCallbackRequest = serde_json::from_value(serde_json::json!({
            "cwd": "/tmp", "tool": "change", "payload": {}
        }))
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
            apply_settings_patch(&orch, &request, &payload, false)
                .await
                .unwrap_err();
            assert_eq!(std::fs::read(&settings_path).unwrap(), before);
            assert_eq!(std::fs::read(&keybinds_path).ok(), keybinds_before);
        }
        apply_settings_patch(
            &orch,
            &request,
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
        // PREF_KEYS gates which keys a `cairn://settings` patch routes to
        // `update_settings`. Every non-deprecated `UpdateSettings` field is meant
        // to be URI-writable (docs/settings.md), so a field added to the DTO
        // without a matching PREF_KEYS entry would be silently rejected as an
        // "unknown settings key". Reflect the DTO's field names via serde and
        // assert PREF_KEYS covers them, so that drift fails CI instead of
        // shipping a dead key.
        const DEPRECATED: &[&str] = &["systemPrompt", "autoStartJobs"];
        let serialized = serde_json::to_value(UpdateSettings::default())
            .expect("UpdateSettings serializes to JSON");
        let fields = serialized
            .as_object()
            .expect("UpdateSettings serializes to an object");
        for key in fields.keys() {
            if DEPRECATED.contains(&key.as_str()) || CONTROL_KEYS.contains(&key.as_str()) {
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

    #[test]
    fn parses_ollama_provider_and_normalizes_base_url() {
        let auth = parse_auth(
            "base_url",
            Some("  http://localhost:11434///  ".to_string()),
        )
        .unwrap();
        assert!(matches!(
            auth,
            ProviderAuth::BaseUrl { url } if url == "http://localhost:11434"
        ));
    }

    #[test]
    fn base_url_requires_valid_http_or_https_url() {
        for value in ["localhost:11434", "ftp://localhost:11434", "://bad"] {
            parse_auth("base_url", Some(value.to_string())).unwrap_err();
        }
        assert!(parse_auth("base_url", Some("https://ollama.example.test/".to_string())).is_ok());
        assert!(parse_auth("base_url", None).is_err());
    }

    #[test]
    fn the_inference_section_parses_validates_and_clears() {
        let parsed = parse_inference(&serde_json::json!({
            "profiles": {"dsv4f-tp2": {"verbs": ["session"]}}
        }))
        .unwrap();
        assert!(parsed.profiles.contains_key("dsv4f-tp2"));
        assert_eq!(parse_inference(&Value::Null).unwrap(), Default::default());
        assert!(parse_inference(&serde_json::json!({"profiles": {"r": {}}})).is_err());
    }

    #[test]
    fn the_served_api_section_parses_validates_and_asks() {
        let parsed = parse_served_api(&serde_json::json!({
            "bind": "0.0.0.0:80",
            "loadWaitSecs": 600
        }))
        .unwrap();
        assert_eq!(parsed.bind.as_deref(), Some("0.0.0.0:80"));
        assert_eq!(parse_served_api(&Value::Null).unwrap(), Default::default());
        assert_eq!(
            served_api_summary(&parsed, None),
            "served API on 0.0.0.0:80"
        );
        assert!(served_api_summary(&Default::default(), Some("127.0.0.1:9"))
            .contains("--served-api-listen holds the listener on 127.0.0.1:9"));
    }

    #[test]
    fn rejects_unknown_keys_with_accepted_list() {
        validate(&["bogusKey"]).unwrap_err();
    }

    fn settings_patch(payload: Value) -> ChangeItem {
        ChangeItem {
            target: "cairn://settings".to_string(),
            mode: ChangeMode::Patch,
            payload: Some(payload),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_settings_patch_names_one_scope_per_section_it_touches() {
        let orch = crate::test_support::bare_orchestrator().await;
        let item = settings_patch(serde_json::json!({
            "keybinds": {}, "models": {}, "expectedRevision": orch.get_settings().revision
        }));
        let scopes: Vec<String> = workspace_settings_authority(&orch, &item)
            .into_iter()
            .map(|request| request.unwrap().scope.shorthand())
            .collect();
        assert_eq!(scopes.len(), 2);
        assert!(scopes.contains(&"workspace/default/settings/models:write".to_string()));
        assert!(scopes.contains(&"workspace/default/settings/keybinds:write".to_string()));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_non_settings_item_names_no_authority_scope() {
        let orch = crate::test_support::bare_orchestrator().await;
        let item = ChangeItem {
            target: "cairn://labels".to_string(),
            mode: ChangeMode::Patch,
            payload: Some(serde_json::json!({"backends": {}})),
        };
        assert!(workspace_settings_authority(&orch, &item).is_empty());
    }

    /// A patch the write would refuse, for a section it cannot parse or a
    /// revision that has moved, is refused while the batch is prepared, so no
    /// card is raised for it, and nothing is written.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_malformed_or_stale_settings_patch_is_refused_before_any_card() {
        let orch = crate::test_support::bare_orchestrator().await;
        let settings_path = settings::get_settings_path(&orch.config_dir);
        let before = std::fs::read(&settings_path).ok();
        let refusal = |payload: Value| {
            let mut outcomes = workspace_settings_authority(&orch, &settings_patch(payload));
            assert_eq!(outcomes.len(), 1, "one refusal, no card");
            outcomes.remove(0).unwrap_err()
        };
        for (payload, says) in [
            (
                serde_json::json!({"accounts": {"add": [{"provider": "nope", "label": "x", "authType": "api_key"}]}}),
                "unknown provider 'nope'",
            ),
            (
                serde_json::json!({"inference": {"bginf": {"url": "http://x"}}}),
                "retired with bginf",
            ),
            (serde_json::json!({"servedApi": {"bind": "lan"}}), ""),
            (
                serde_json::json!({"buildServices": {"upsert": [{"name": "x"}]}}),
                "require a 'config' object",
            ),
            (
                serde_json::json!({"gitIdentities": {"add": [{"label": "x"}]}}),
                "name",
            ),
            (
                serde_json::json!({"keybinds": {}, "expectedRevision": "stale"}),
                "",
            ),
            (
                serde_json::json!({"models": {"pools": [{"id": "lg", "band": {"min": 0.5}}], "ladder": [{"model": "claude/opus", "level": 0.8}], "defaultModels": ["lg"]}}),
                "no longer takes numeric levels",
            ),
        ] {
            let error = refusal(payload.clone());
            assert!(error.contains(says), "{payload}: {error}");
        }
        assert_eq!(std::fs::read(&settings_path).ok(), before);
    }

    #[test]
    fn detects_workspace_settings_patch_only() {
        let item = |target: &str, mode: ChangeMode| ChangeItem {
            target: target.to_string(),
            mode,
            payload: None,
        };
        // A read-shaped mode or a different target is not a settings write.
        assert!(!is_workspace_settings_mutation(&item(
            "cairn://settings",
            ChangeMode::Create
        )));
    }
}
