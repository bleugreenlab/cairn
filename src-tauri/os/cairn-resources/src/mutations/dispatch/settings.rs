use super::super::build_failure;
use super::super::settings::apply_settings_patch;
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_uri::CairnResource;

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<(String, Option<serde_json::Value>)>> {
    if let Some(payload) = item
        .payload
        .as_ref()
        .filter(|_| item.mode == ChangeMode::Patch)
    {
        let accounts = match resource {
            CairnResource::Settings => payload.get("accounts"),
            CairnResource::SettingsSection {
                section: cairn_uri::SettingsSection::Accounts,
            } => Some(payload),
            _ => None,
        };
        if let Some(accounts) = accounts {
            cairn_core::operator_requests::settings_change::refuse_accounts_auth_value(accounts)
                .map_err(|error| build_failure(index, item, error))?;
        }
    }
    let mut data = None;
    let draft = item
        .payload
        .as_ref()
        .and_then(|payload| cairn_common::blocking_append::settings_patch_draft(resource, payload));
    let summary = match (resource, item.mode) {
        (_, ChangeMode::Patch) if draft.is_some() => {
            let (section, draft) = draft.expect("Settings patch has a draft");
            if !dry_run
                && cairn_core::operator_requests::settings_change::apply_with_grant(
                    orch, request, section, draft, None,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?
            {
                return Ok(Some((format!("Saved {}", section.as_str()), None)));
            }
            let filed = cairn_core::operator_requests::settings_change::propose(
                orch, request, section, draft, dry_run,
            )
            .await
            .map_err(|error| build_failure(index, item, error))?;
            match filed {
                Some(filed) => {
                    let summary = format!(
                        "{} draft awaits operator confirmation: {}",
                        section.as_str(),
                        filed.request.uri
                    );
                    data = Some(serde_json::json!(filed));
                    summary
                }
                None => format!(
                    "Would file a {} draft for operator confirmation",
                    section.as_str()
                ),
            }
        }
        (CairnResource::Settings, ChangeMode::Patch) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "mode=patch requires payload"))?;
            let (summary, filed) = workspace_document(orch, request, payload, dry_run)
                .await
                .map_err(|error| build_failure(index, item, error))?;
            if !filed.is_empty() {
                data = Some(serde_json::json!({ "settingsDrafts": filed }));
            }
            summary
        }
        (CairnResource::SettingsSection { section }, ChangeMode::Patch)
            if super::super::settings::direct_document_section(*section) =>
        {
            let value = item
                .payload
                .as_ref()
                .and_then(|payload| payload.get("value"))
                .ok_or_else(|| build_failure(index, item, "mode=patch requires value"))?;
            let document = serde_json::json!({ (section.as_str()): value });
            apply_settings_patch(orch, request, &document, dry_run)
                .await
                .map_err(|error| build_failure(index, item, error))?
        }
        (CairnResource::SettingsSection { section }, ChangeMode::Patch) => {
            if let Some((_, owner, issue)) = super::super::settings::SECTION_GAPS
                .iter()
                .find(|(key, _, _)| key == section)
            {
                return Err(build_failure(
                    index,
                    item,
                    format!(
                        "{} drafts are pending ({owner}, {issue}); use the workspace settings operation at cairn://settings",
                        section.as_str()
                    ),
                ));
            }
            let why = match section {
                cairn_uri::SettingsSection::Github => {
                    "GitHub connection drafts are a separate follow-up to cairn://p/cairn/9718"
                }
                _ => "This settings section does not accept drafts",
            };
            return Err(build_failure(index, item, why));
        }
        _ => return Ok(None),
    };
    Ok(Some((summary, data)))
}

async fn workspace_document(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &serde_json::Value,
    dry_run: bool,
) -> Result<(String, Vec<String>), String> {
    use super::super::settings::{expected_revision, whole_document_draft_section};
    use cairn_core::operator_requests::settings_change::{
        accounts_patch_baseline, apply_with_grant, document_snapshot, propose_against,
    };
    use cairn_uri::SettingsSection;

    let mut remaining = payload
        .as_object()
        .cloned()
        .ok_or("Expected a workspace settings object")?;
    let expected = expected_revision(&remaining)?;
    let baselines = cairn_config::settings::with_settings_revision(
        &orch.config_dir,
        expected.as_deref(),
        || {
            remaining
                .keys()
                .filter_map(|key| whole_document_draft_section(key))
                .map(|section| {
                    let digest = if section == SettingsSection::Storage {
                        cairn_config::storage::load_saved_storage(&orch.config_dir)
                            .digest()
                            .to_owned()
                    } else if section == SettingsSection::Accounts {
                        accounts_patch_baseline(orch, remaining[section.as_str()].clone())?
                    } else {
                        document_snapshot(orch, section)?.1
                    };
                    Ok((section, digest))
                })
                .collect::<Result<std::collections::BTreeMap<_, _>, String>>()
        },
    )?;
    let mut proposals = Vec::new();
    for (key, value) in &remaining {
        let Some(section) = whole_document_draft_section(key) else {
            continue;
        };
        let draft = if section == SettingsSection::Storage {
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
            serde_json::Value::Object(draft)
        } else {
            serde_json::json!({"value": value, "wait": false})
        };
        let digest = &baselines[&section];
        propose_against(orch, request, section, &draft, true, Some(digest)).await?;
        proposals.push((section, draft, digest));
    }
    for (section, _, _) in &proposals {
        remaining.remove(section.as_str());
    }
    let mut summary = Vec::new();
    if !remaining.is_empty() || proposals.is_empty() {
        summary.push(
            apply_settings_patch(
                orch,
                request,
                &serde_json::Value::Object(remaining),
                dry_run,
            )
            .await?,
        );
    }
    let mut filed = Vec::new();
    for (section, draft, digest) in proposals {
        if dry_run {
            summary.push(format!("Would propose {}", section.as_str()));
        } else if apply_with_grant(orch, request, section, &draft, Some(digest)).await? {
            summary.push(format!("Saved {}", section.as_str()));
        } else if let Some(request) =
            propose_against(orch, request, section, &draft, false, Some(digest)).await?
        {
            summary.push(format!(
                "Proposed {}: {}",
                section.as_str(),
                request.request.uri
            ));
            filed.push(request.request.uri);
        }
    }
    Ok((summary.join("; "), filed))
}
