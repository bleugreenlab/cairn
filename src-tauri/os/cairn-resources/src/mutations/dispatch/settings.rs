use super::super::build_failure;
use super::super::settings::apply_settings_patch;
use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::values::ResourceMutationResult;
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
            let draft = draft.expect("Settings patch has a draft");
            let section = draft.section;
            if !dry_run
                && draft.project.is_none()
                && cairn_core::operator_requests::settings_change::apply_with_grant(
                    orch,
                    request,
                    section,
                    draft.payload,
                    None,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?
            {
                return Ok(Some((format!("Saved {}", section.as_str()), None)));
            }
            let filed = super::super::settings::propose_draft(orch, request, &draft, dry_run)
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
            apply_settings_patch(orch, &document, dry_run)
                .await
                .map_err(|error| build_failure(index, item, error))?
        }
        (CairnResource::SettingsSection { .. }, ChangeMode::Patch) => {
            return Err(build_failure(
                index,
                item,
                "This settings section does not accept drafts",
            ));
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
        propose_batch,
    };
    use cairn_uri::SettingsSection;

    let mut remaining = payload
        .as_object()
        .cloned()
        .ok_or("Expected a workspace settings object")?;
    let expected = expected_revision(&remaining)?;
    let owned_key = |key: &str| {
        SettingsSection::parse(key).is_some_and(cairn_common::requests::owned_settings_draft)
    };
    let owned = remaining.keys().any(|key| owned_key(key));
    if owned
        && remaining
            .keys()
            .any(|key| key != "expectedRevision" && !owned_key(key))
    {
        return Err("Split owned settings drafts from other workspace settings writes".into());
    }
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
            super::super::settings::workspace_storage_draft(value)?
        } else {
            serde_json::json!({"value": value, "wait": false})
        };
        let digest = &baselines[&section];
        if !owned {
            propose_against(orch, request, section, &draft, true, Some(digest)).await?;
        }
        proposals.push((section, draft, digest));
    }
    if owned {
        let filed = propose_batch(orch, request, &proposals, dry_run).await?;
        let uris: Vec<_> = filed.into_iter().map(|draft| draft.request.uri).collect();
        let summary = if dry_run {
            format!(
                "Would file {} settings drafts for confirmation",
                proposals.len()
            )
        } else {
            format!(
                "Filed settings drafts for confirmation: {}",
                uris.join(", ")
            )
        };
        return Ok((summary, uris));
    }
    for (section, _, _) in &proposals {
        remaining.remove(section.as_str());
    }
    let mut summary = Vec::new();
    if remaining.keys().any(|key| key != "expectedRevision") || proposals.is_empty() {
        summary.push(
            apply_settings_patch(orch, &serde_json::Value::Object(remaining), dry_run).await?,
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn owned_settings_read_patch_loop_uses_the_same_intents_at_both_addresses() {
        use super::super::dispatch_resource_change;
        use super::super::issue_mutation_tests::{change_item, seed_running_node};
        use cairn_common::requests::{RequestFilter, RequestKind, SettingsChangeFacts};
        use cairn_uri::SettingsSection;

        cairn_core::security::secret_store::open_for_test();
        let orch = crate::test_support::bare_orchestrator().await;
        let (_, _, run_id) = seed_running_node(&orch).await;
        let request = serde_json::from_value(
            json!({"cwd":"/tmp","tool":"change","run_id":run_id,"payload":{}}),
        )
        .unwrap();
        let listed = || async {
            cairn_db::storage::requests::list_requests(
                &orch.db.local,
                "default",
                &RequestFilter {
                    kind: Some(RequestKind::SettingsChange),
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap()
        };

        let mut proposals = serde_json::Map::new();
        let mut by_section = std::collections::BTreeMap::new();
        for section in SettingsSection::ALL {
            if !cairn_common::requests::owned_settings_draft(section) {
                continue;
            }
            let snapshot: serde_json::Value = serde_json::from_str(
                &crate::settings::read_section(&orch, section, true)
                    .await
                    .unwrap(),
            )
            .unwrap();
            let digest = snapshot["digest"].as_str().unwrap();
            let intent = match section {
                SettingsSection::EnabledProviders => json!({"enabledProviders": snapshot["value"]}),
                SettingsSection::Inference => json!({"profiles": snapshot["value"]["profiles"]}),
                SettingsSection::Channels
                | SettingsSection::GitIdentities
                | SettingsSection::ServedApi => json!({}),
                SettingsSection::BuildServices => {
                    json!({"op": "delete", "name": "absent-test-service"})
                }
                SettingsSection::UnfencedExecutors => {
                    json!({"op": "revoke", "executor": "absent-test-machine"})
                }
                _ => unreachable!(),
            };
            let target = format!("cairn://settings/{}", section.as_str());
            proposals.insert(section.as_str().into(), intent.clone());
            let item = change_item(
                &target,
                ChangeMode::Patch,
                Some(json!({"value": intent, "fromDigest": digest, "wait":false})),
            );
            dispatch_resource_change(&orch, &request, 0, &item, false)
                .await
                .unwrap();
            let saved = listed().await;
            let filed = saved
                .iter()
                .find(|row| row.target_identity == target)
                .unwrap();
            let facts: SettingsChangeFacts =
                serde_json::from_str(filed.target.as_deref().unwrap()).unwrap();
            assert_eq!(facts.section, section);
            assert_eq!(facts.from_digest, digest);
            assert!(facts.diff.is_empty(), "{section}: {:?}", facts.diff);
            assert!(facts.secret_slots.is_empty());
            by_section.insert(section, facts);
        }
        let before = listed().await.len();
        let revision = orch.get_settings().revision;
        proposals.insert("expectedRevision".into(), json!(revision));
        let payload = serde_json::Value::Object(proposals);
        let parent = change_item("cairn://settings", ChangeMode::Patch, Some(payload.clone()));
        dispatch_resource_change(&orch, &request, 0, &parent, true)
            .await
            .unwrap();
        assert_eq!(listed().await.len(), before);

        let mut invalid = payload;
        invalid["inference"] = json!({"bginf": true});
        let malformed = change_item("cairn://settings", ChangeMode::Patch, Some(invalid));
        assert!(
            dispatch_resource_change(&orch, &request, 0, &malformed, false)
                .await
                .is_err()
        );
        assert_eq!(listed().await.len(), before);

        dispatch_resource_change(&orch, &request, 0, &parent, false)
            .await
            .unwrap();
        assert_eq!(orch.get_settings().revision, revision);
        let settled = listed().await;
        for (section, expected) in by_section {
            let target = format!("cairn://settings/{}", section.as_str());
            let filed = settled
                .iter()
                .find(|row| {
                    row.target_identity == target
                        && row.state == cairn_common::requests::RequestState::Open
                })
                .unwrap();
            let facts: SettingsChangeFacts =
                serde_json::from_str(filed.target.as_deref().unwrap()).unwrap();
            assert_eq!(facts, expected, "{section}");
        }
    }

    #[tokio::test]
    async fn a_project_transport_is_proposed_at_its_section_and_never_reaches_the_repository() {
        use super::super::dispatch_resource_change;
        use super::super::issue_mutation_tests::{change_item, seed_running_node};
        use cairn_core::channels::{preferred_transport, ConversationProvider};
        use cairn_uri::SettingsSection::Channels;

        cairn_core::security::secret_store::open_for_test();
        let orch = crate::test_support::bare_orchestrator().await;
        let (_, _, run_id) = seed_running_node(&orch).await;
        let db = &orch.db.local;
        let text =
            |sql: &'static str| async move { db.query_opt_text(sql, ()).await.unwrap().unwrap() };
        let id = text("SELECT id FROM projects LIMIT 1").await;
        let key = text("SELECT key FROM projects LIMIT 1").await;
        let repo = tempfile::tempdir().unwrap();
        let config = repo.path().join(".cairn/config.yaml");
        std::fs::create_dir_all(config.parent().unwrap()).unwrap();
        std::fs::write(&config, "setupCommands: [bun install]\n").unwrap();
        db.execute(
            "UPDATE projects SET repo_path = ?1 WHERE id = ?2",
            (repo.path().to_str().unwrap(), id.as_str()),
        )
        .await
        .unwrap();
        let request = serde_json::from_value(
            json!({"cwd":"/tmp","tool":"change","run_id":run_id,"payload":{}}),
        )
        .unwrap();
        let settings = cairn_uri::parse_uri(&format!("cairn://p/{key}/settings"))
            .unwrap()
            .to_uri();
        for payload in [
            json!({"preferredTransport": "telegram"}),
            json!({"channels": {"preferredTransport": "telegram"}}),
        ] {
            let refused = dispatch_resource_change(
                &orch,
                &request,
                0,
                &change_item(&settings, ChangeMode::Patch, Some(payload)),
                false,
            )
            .await
            .err()
            .unwrap();
            assert!(
                refused.error.contains("cairn:@/settings/channels"),
                "{}",
                refused.error
            );
        }

        let address = format!("{settings}/channels");
        let filed = dispatch_resource_change(
            &orch,
            &request,
            0,
            &change_item(
                &address,
                ChangeMode::Patch,
                Some(json!({"value": {"preferredTransport": "telegram"}, "wait": false})),
            ),
            false,
        )
        .await
        .map_err(|failure| failure.error)
        .unwrap();
        let read = || async {
            serde_json::from_str::<serde_json::Value>(
                &crate::settings::read_project_section(&orch, &key, Channels, true)
                    .await
                    .unwrap(),
            )
            .unwrap()
        };
        let proposed = read().await;
        assert_eq!(proposed["value"], json!({"preferredTransport": null}));
        assert_eq!(proposed["openDrafts"].as_array().unwrap().len(), 1);
        assert!(
            filed
                .summary
                .contains(proposed["openDrafts"][0].as_str().unwrap()),
            "{}",
            filed.summary
        );

        preferred_transport::save_as_operator(
            &orch,
            Some(&id),
            Some(ConversationProvider::Telegram),
        )
        .await
        .unwrap();
        let saved = read().await;
        assert_eq!(saved["value"], json!({"preferredTransport": "telegram"}));
        assert_eq!(saved["openDrafts"], json!([]));
        assert_ne!(saved["digest"], proposed["digest"]);
        assert_eq!(
            crate::settings::preferred_transport_line(&orch, &key)
                .await
                .unwrap(),
            "- preferredTransport: `telegram` (project override)\n"
        );
        assert_eq!(
            std::fs::read_to_string(&config).unwrap(),
            "setupCommands: [bun install]\n"
        );
        assert_eq!(
            std::fs::read_dir(config.parent().unwrap()).unwrap().count(),
            1
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn owned_parent_preflight_refuses_mixed_or_stale_writes_before_filing() {
        let orch = crate::test_support::bare_orchestrator().await;
        let request =
            serde_json::from_value(json!({"cwd":"/tmp","tool":"change","payload":{}})).unwrap();
        let before = orch.get_settings().revision;
        for (payload, expected) in [
            (
                json!({"inference": {}, "accounts": {}}),
                "Split owned settings drafts",
            ),
            (
                json!({"inference": {}, "bogus": true}),
                "Split owned settings drafts",
            ),
            (
                json!({"inference": {}, "expectedRevision": "stale"}),
                "settings revision conflict",
            ),
        ] {
            for dry_run in [true, false] {
                let error = workspace_document(&orch, &request, &payload, dry_run)
                    .await
                    .unwrap_err();
                assert!(error.contains(expected), "{error}");
                assert_eq!(orch.get_settings().revision, before);
                let drafts = cairn_db::storage::requests::list_requests(
                    &orch.db.local,
                    "default",
                    &cairn_common::requests::RequestFilter {
                        kind: Some(cairn_common::requests::RequestKind::SettingsChange),
                        ..Default::default()
                    },
                    None,
                )
                .await
                .unwrap();
                assert!(drafts.is_empty(), "a refused write filed a settings draft");
            }
        }
    }
}
