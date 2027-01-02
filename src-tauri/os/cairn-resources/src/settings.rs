use cairn_core::internal::orchestrator::Orchestrator;

async fn open_settings_drafts(orch: &Orchestrator, address: &str) -> Result<Vec<String>, String> {
    use cairn_common::requests::{RequestFilter, RequestKind, RequestState};

    let open = cairn_core::operator_requests::list(
        orch,
        RequestFilter {
            status: Some(RequestState::Open),
            kind: Some(RequestKind::SettingsChange),
            ..RequestFilter::default()
        },
        None,
    )
    .await?;
    Ok(open
        .into_iter()
        .filter(|request| request.target_identity == address)
        .map(|request| request.uri)
        .collect())
}

pub(super) async fn read_section(
    orch: &Orchestrator,
    section: cairn_uri::SettingsSection,
    json: bool,
) -> Result<String, String> {
    match section {
        cairn_uri::SettingsSection::Storage => {
            let saved = cairn_core::config::storage::load_saved_storage(&orch.config_dir);
            let digest = saved.digest().to_owned();
            let settings = saved.settings?;
            let open_drafts = open_settings_drafts(orch, "cairn://settings/storage").await?;
            let value = cairn_config::storage::backup_wire_value(&settings.backup());
            let backend = orch
                .db
                .booted_storage()
                .as_ref()
                .map_or(&settings.backend, |booted| &booted.backend);
            let destinations: Vec<_> = settings
                .destinations(backend)
                .into_iter()
                .map(|destination| {
                    serde_json::json!({
                        "id": destination.id,
                        "label": destination.label,
                        "target": destination.target,
                        "schedule": cairn_config::storage::backup_wire_value(&destination.schedule),
                    })
                })
                .collect();
            let summary = cairn_backup::backup::summary(orch).await?;
            let mut status =
                serde_json::to_value(summary.destinations).map_err(|error| error.to_string())?;
            if let Some(rows) = status.as_array_mut() {
                for row in rows {
                    if let Some(row) = row.as_object_mut() {
                        row.remove("problem");
                    }
                    if let Some(subjects) = row["subjects"].as_array_mut() {
                        for subject in subjects {
                            for kind in ["last", "lastOk"] {
                                if let Some(run) = subject[kind].as_object_mut() {
                                    run.remove("detail");
                                }
                                for field in ["compressedBytes", "uploadedBytes"] {
                                    if let Some(bytes) = subject[kind][field].as_i64() {
                                        subject[kind][field] = bytes.to_string().into();
                                    }
                                }
                            }
                        }
                    }
                }
            }
            let snapshot = serde_json::json!({
                "value": value,
                "backend": settings.backend,
                "destinations": destinations,
                "destinationStatus": status,
                "digest": digest,
                "requiresOperator": true,
                "openDrafts": open_drafts,
                "approvalHost": cairn_core::operator_requests::settings_change::approval_host(),
            });
            let snapshot =
                serde_json::to_string_pretty(&snapshot).map_err(|error| error.to_string())?;
            if json {
                return Ok(snapshot);
            }
            Ok(format!(
                "# Backups\n\nDigest: `{digest}`\n\nChanges require operator confirmation.\n\n```json\n{snapshot}\n```\n\n{}",
                open_drafts.join("\n")
            ))
        }
        cairn_uri::SettingsSection::Accounts => {
            let rows = cairn_core::operator_requests::settings_change::account_draft_rows(orch)?;
            let open_drafts = open_settings_drafts(orch, "cairn://settings/accounts").await?;
            if json {
                return serde_json::to_string_pretty(&serde_json::json!({
                    "value": rows,
                    "requiresOperator": true,
                    "openDrafts": open_drafts,
                }))
                .map_err(|error| error.to_string());
            }
            let value = serde_json::to_string_pretty(&rows).map_err(|error| error.to_string())?;
            let drafts = open_drafts.join("\n");
            Ok(format!(
                "# Provider accounts\n\n```json\n{value}\n```\n\n{drafts}"
            ))
        }
        cairn_uri::SettingsSection::Github => {
            let (value, digest) =
                cairn_core::operator_requests::settings_change::github_snapshot(orch).await?;
            let open_drafts = open_settings_drafts(orch, "cairn://settings/github").await?;
            let snapshot = serde_json::to_string_pretty(&serde_json::json!({
                "value": value,
                "digest": digest,
                "requiresOperator": true,
                "openDrafts": open_drafts,
                "approvalHost": cairn_core::operator_requests::settings_change::approval_host(),
            }))
            .map_err(|error| error.to_string())?;
            if json {
                return Ok(snapshot);
            }
            Ok(format!(
                "# GitHub\n\nDigest: `{digest}`\n\nChanges require operator confirmation.\n\n```json\n{snapshot}\n```\n\n{}",
                open_drafts.join("\n")
            ))
        }
        cairn_uri::SettingsSection::Keybinds => section_snapshot(
            "Keybinds",
            &serde_json::json!({ "set": orch.get_keybinds().keybinds }),
            false,
            json,
        ),
        section => {
            let (value, digest) =
                cairn_core::operator_requests::settings_change::document_snapshot(orch, section)?;
            let gated = cairn_common::requests::document_settings_draft(section)
                || cairn_common::requests::owned_settings_draft(section);
            let drafts = if gated {
                use cairn_common::requests::{RequestFilter, RequestKind, RequestState};
                let address = format!("cairn://settings/{}", section.as_str());
                cairn_core::operator_requests::list(
                    orch,
                    RequestFilter {
                        status: Some(RequestState::Open),
                        kind: Some(RequestKind::SettingsChange),
                        ..RequestFilter::default()
                    },
                    None,
                )
                .await?
                .into_iter()
                .filter_map(|request| (request.target_identity == address).then_some(request.uri))
                .collect::<Vec<_>>()
            } else {
                vec![]
            };
            if json {
                Ok(serde_json::json!({
                    "value": value, "digest": digest,
                    "requiresOperator": !crate::mutations::settings::direct_document_section(section),
                    "openDrafts": drafts,
                    "approvalHost": cairn_core::operator_requests::settings_change::approval_host(),
                })
                .to_string())
            } else {
                Ok(format!(
                    "# {}\n\nDigest: `{digest}`\n\n```json\n{value}\n```\n\n{}",
                    section.as_str(),
                    drafts.join("\n")
                ))
            }
        }
    }
}

pub(super) async fn read_project_section(
    orch: &Orchestrator,
    project: &str,
    section: cairn_uri::SettingsSection,
    json: bool,
) -> Result<String, String> {
    use cairn_core::channels::preferred_transport;

    let saved = preferred_transport::by_key(orch, project).await?;
    let digest = preferred_transport::digest(&saved);
    let address = cairn_common::requests::settings_address(Some(&saved.project.key), section);
    let drafts = open_settings_drafts(orch, &address).await?;
    if json {
        return Ok(serde_json::json!({
            "value": {"preferredTransport": saved.preferred},
            "workspaceDefault": preferred_transport::workspace_default(orch),
            "digest": digest,
            "requiresOperator": true,
            "openDrafts": drafts,
            "approvalHost": cairn_core::operator_requests::settings_change::approval_host(),
        })
        .to_string());
    }
    Ok(format!(
        "# Channel settings — {}\n\nDigest: `{digest}`\n\nChanges require operator confirmation.\n\n{}\n{}",
        saved.project.key,
        preferred_transport_line(orch, project).await?,
        drafts.join("\n")
    ))
}

pub(super) async fn preferred_transport_line(
    orch: &Orchestrator,
    project: &str,
) -> Result<String, String> {
    let effective =
        cairn_core::channels::preferred_transport::effective(orch, Some(project)).await?;
    Ok(match effective {
        Some((provider, source)) => {
            format!("- preferredTransport: `{provider}` ({})\n", source.label())
        }
        None => "- preferredTransport: none set\n".to_string(),
    })
}

fn section_snapshot(
    title: &str,
    value: &serde_json::Value,
    requires_operator: bool,
    json: bool,
) -> Result<String, String> {
    use sha2::{Digest, Sha256};

    let serialized = serde_json::to_string_pretty(value).map_err(|error| error.to_string())?;
    let digest = format!("{:x}", Sha256::digest(serialized.as_bytes()));
    if json {
        return serde_json::to_string_pretty(&serde_json::json!({
            "value": value,
            "digest": digest,
            "requiresOperator": requires_operator,
            "openDrafts": [],
        }))
        .map_err(|error| error.to_string());
    }
    Ok(format!(
        "# {title}\n\nDigest: `{digest}`\n\n```json\n{serialized}\n```"
    ))
}

fn yes_no(value: bool) -> &'static str {
    if value {
        "yes"
    } else {
        "no"
    }
}

fn model_defaults(settings: &cairn_core::models::Settings) -> String {
    let line = |key: &str, value: Option<&str>, unset: String| match value {
        Some(model) => format!("- {key}: `{model}`\n"),
        None => format!("- {key}: unset ({unset})\n"),
    };
    [
        line(
            "decisionModel",
            settings.decision_model.as_deref(),
            "the catalog's best decision offer".into(),
        ),
        line(
            "imageModel",
            settings.image_model.as_deref(),
            "a request naming no model is refused".into(),
        ),
        line(
            "speechModel",
            settings.speech_model.as_deref(),
            "a request naming no model is refused".into(),
        ),
        line(
            "embeddingModel",
            settings
                .embedding_model
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty()),
            "workspace embeddings are paused".into(),
        ),
    ]
    .concat()
}

pub(super) async fn read_settings(orch: &Orchestrator) -> Result<String, String> {
    let mut out = String::from("# Workspace settings\n\n");

    // WHY: runtime probes and awaits must run only after the workspace settings
    // lock is released, so the YAML-backed sections are captured together here.
    let snapshot =
        cairn_core::config::settings::with_settings_revision(&orch.config_dir, None, || {
            Ok((
                cairn_core::config::settings::load_settings_snapshot(&orch.config_dir)?,
                cairn_core::config::settings::load_inference(&orch.config_dir),
                cairn_core::config::settings::load_served_api(&orch.config_dir),
                cairn_core::config::settings::load_build_services(&orch.config_dir),
            ))
        });
    let (settings, inference, served, build_services) =
        snapshot.map_err(|error| format!("Settings unavailable: {error}"))?;

    out.push_str(&format!(
        "Revision: `{}` (settings.yaml)\n\n",
        settings.revision
    ));
    out.push_str("## App preferences\n\n");
    out.push_str(&format!(
        "- maxThinkingTokens: {}\n",
        settings
            .max_thinking_tokens
            .map(|t| t.to_string())
            .unwrap_or_else(|| "disabled".to_string())
    ));
    out.push_str(&format!("- mergeType: {:?}\n", settings.merge_type));
    out.push_str(&format!(
        "- orphanCleanupDays: {}\n",
        settings.orphan_cleanup_days
    ));
    out.push_str(&format!(
        "- repoTargetSweepDays: {}\n",
        settings.repo_target_sweep_days
    ));
    out.push_str(&format!("- bugReports: {}\n", yes_no(settings.bug_reports)));
    out.push_str(&format!(
        "- thinkingDisplayMode: {:?}\n",
        settings.thinking_display_mode
    ));
    out.push_str(&format!(
        "- maxConcurrentExecutions: {}\n",
        settings.max_concurrent_executions
    ));
    out.push_str(&format!(
        "- maxPacedExecutions: {}\n",
        settings.max_paced_executions
    ));
    out.push_str(&format!(
        "- threadCompactThreshold: {}\n",
        settings.thread_compact_threshold
    ));
    out.push_str(&format!(
        "- seedBudgetTokens: {}\n",
        settings.seed_budget_tokens
    ));
    out.push_str(&format!("- seedEras: {}\n", settings.seed_eras));
    out.push_str(&model_defaults(&settings));
    out.push_str(&format!(
        "- externalReplies: {:?}\n\n",
        settings.external_replies
    ));
    let channel = cairn_mcp::channels::runtime_status(orch, "imessage").await;
    out.push_str("## Operator presence (read-only)\n\n");
    out.push_str(&format!("- presenceMode: {:?}\n", channel.presence_mode));
    out.push_str(&format!(
        "- operatorPresence: {:?}\n\n",
        channel.operator_presence
    ));

    out.push_str("## Backends\n\n");
    out.push_str(&format!(
        "- enabledProviders: {}\n",
        settings.enabled_providers.join(", ")
    ));
    match &settings.models {
        Some(models) => {
            let pools: Vec<&str> = models.pools.iter().map(|pool| pool.id.as_str()).collect();
            let defaults: Vec<String> = models
                .default_models
                .iter()
                .map(ToString::to_string)
                .collect();
            out.push_str(&format!("- pools: {}\n", pools.join(", ")));
            out.push_str(&format!("- ladder: {} model(s)\n", models.ladder.len()));
            out.push_str(&format!("- defaultModels: [{}]\n", defaults.join(", ")));
        }
        None => out.push_str("- models: not converted yet\n"),
    }
    out.push_str("- The pools, bands and ladder: cairn://models/ladder\n\n");

    let catalog = orch.get_model_catalog();
    if !catalog.is_empty() {
        out.push_str("## Model catalog (read-only)\n\n");
        for entry in &catalog {
            let visible = entry.models.iter().filter(|m| !m.hidden).count();
            out.push_str(&format!("- {}: {} model(s)", entry.backend, visible));
            if let Some(error) = &entry.error {
                out.push_str(&format!(" — error: {error}"));
            }
            out.push('\n');
        }
        out.push('\n');
    }

    if let Ok(snapshots) = orch.provider_usage_snapshots.read() {
        if !snapshots.is_empty() {
            out.push_str("## Provider usage (read-only)\n\n");
            let mut keys: Vec<&(String, Option<String>)> = snapshots.keys().collect();
            keys.sort();
            for key in keys {
                let snapshot = &snapshots[key];
                out.push_str(&format!(
                    "- {}{}: {} window(s)",
                    snapshot.backend,
                    key.1
                        .as_deref()
                        .map(|id| format!(" account {id}"))
                        .unwrap_or_default(),
                    snapshot.windows.len()
                ));
                if let Some(reason) = &snapshot.unsupported_reason {
                    out.push_str(&format!(" — unsupported: {reason}"));
                } else if let Some(error) = &snapshot.error {
                    out.push_str(&format!(" — error: {error}"));
                }
                out.push('\n');
            }
            out.push('\n');
        }
    }

    out.push_str("## Git identities\n\n");
    let identities = orch.list_git_identities();
    if identities.is_empty() {
        out.push_str("None configured.\n\n");
    } else {
        for (index, identity) in identities.iter().enumerate() {
            let default = if index == 0 { " (default)" } else { "" };
            out.push_str(&format!(
                "- `{}` — {} <{}>{}\n",
                identity.id, identity.name, identity.email, default
            ));
        }
        out.push('\n');
    }

    out.push_str("## Provider accounts\n\n");
    out.push_str(
        "`cairn auth login claude` adds a Claude subscription profile; `--account <id>` re-authenticates one listed here.\n\n",
    );
    match orch.list_accounts(None) {
        Err(reason) => out.push_str(&format!("Provider accounts unavailable: {reason}\n\n")),
        Ok(accounts) if accounts.is_empty() => out.push_str("None configured.\n\n"),
        Ok(accounts) => {
            for account in &accounts {
                out.push_str(&format!(
                    "- `{}` — {} [{:?}] auth={} source={:?}\n",
                    account.id,
                    account.label,
                    account.api_provider,
                    account.auth_type,
                    account.source
                ));
            }
            out.push('\n');
        }
    }

    out.push_str("## Keybinds\n\n");
    let keybinds = orch.get_keybinds();
    if keybinds.keybinds.is_empty() {
        out.push_str("No customizations (defaults in effect).\n\n");
    } else {
        for keybind in &keybinds.keybinds {
            let combo = if keybind.sequence.is_empty() {
                "(disabled)".to_string()
            } else {
                keybind
                    .sequence
                    .iter()
                    .map(|stroke| {
                        let mut parts = stroke
                            .modifiers
                            .iter()
                            .map(|modifier| modifier.normalized_name())
                            .collect::<Vec<_>>();
                        parts.push(&stroke.key);
                        parts.join("+")
                    })
                    .collect::<Vec<_>>()
                    .join(" ")
            };
            out.push_str(&format!("- {}: {}\n", keybind.action, combo));
        }
        out.push('\n');
    }

    out.push_str("## Build services\n\n");
    let services = orch.build_service_statuses_from_config(build_services);
    if services.is_empty() {
        out.push_str("None configured.\n\n");
    } else {
        for service in &services {
            let fitness: String = service
                .fitness
                .iter()
                .map(|sentence| format!("; {sentence}"))
                .collect();
            out.push_str(&format!(
                "- `{}` — enabled={} installed={} reachable={}{}\n",
                service.name,
                yes_no(service.enabled),
                yes_no(service.installed),
                yes_no(service.reachable),
                fitness
            ));
        }
        out.push('\n');
    }

    out.push_str("## Inference\n\n");
    if inference.profiles.is_empty() {
        out.push_str("- profile declarations: none\n");
    }
    for (profile, declared) in &inference.profiles {
        let verbs = declared
            .verbs
            .as_ref()
            .map_or("unstated".to_string(), |verbs| {
                verbs
                    .iter()
                    .map(|verb| verb.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            });
        out.push_str(&format!("- profile {profile}: verbs {verbs}\n"));
    }
    if inference.retired_bginf_link {
        out.push_str("- the retired bginf link (`inference.bginf`) is still in settings.yaml and is ignored; writing this section drops it\n");
    }
    out.push_str("- the records themselves: cairn://inference\n\n");

    out.push_str("## Served API\n\n");
    {
        use cairn_core::internal::orchestrator::served_api::{listener, listener_status};
        match &served.bind {
            None => out.push_str("- bind: none (off)\n"),
            Some(bind) => out.push_str(&format!(
                "- bind: {bind} ({})\n",
                if served.tls.is_some() {
                    "TLS"
                } else {
                    "plain HTTP"
                }
            )),
        }
        if let Some(flag) = listener::flag() {
            out.push_str(&format!(
                "- held by the orch's --served-api-listen {flag}, over the bind\n"
            ));
        }
        out.push_str(&format!(
            "- listener: {} (follows a write at once)\n",
            listener_status()
        ));
    }
    out.push_str(&format!("- load wait: {}s\n", served.load_wait().as_secs()));
    out.push_str("- clients and status: cairn://models/clients\n\n");

    out.push_str("## GitHub (read-only)\n\n");
    match cairn_core::github::credentials::get_github_credentials(&orch.db.local).await {
        Ok(creds) => {
            out.push_str(&format!(
                "- configured: {}\n",
                yes_no(creds.app_id.is_some())
            ));
            if let Some(slug) = &creds.app_slug {
                out.push_str(&format!("- app: {slug}\n"));
            }
            if let Some(installation) = creds.installation_id {
                out.push_str(&format!("- installation: {installation}\n"));
            }
        }
        Err(error) => out.push_str(&format!("- status unavailable: {error}\n")),
    }
    match cairn_core::ingress::channel::get_relay_channel(&orch.db.local).await {
        Ok(channel) => out.push_str(&format!(
            "- relay channel: {}\n",
            if channel.channel_id.is_some() {
                "configured"
            } else {
                "not configured"
            }
        )),
        Err(error) => out.push_str(&format!("- relay channel unavailable: {error}\n")),
    }
    out.push('\n');

    out.push_str(&secret_store_section(
        &cairn_core::security::secret_store_escrow::summary(orch).await,
    ));

    out.push_str("\n## Backups (read-only)\n\n");
    match cairn_backup::backup::summary(orch).await {
        Ok(summary) => out.push_str(&summary.render()),
        Err(error) => out.push_str(&format!("- status unavailable: {error}\n")),
    }

    Ok(out)
}

fn when(at: Option<i64>) -> String {
    at.and_then(|at| chrono::DateTime::from_timestamp(at, 0))
        .map_or("never".into(), |at| {
            at.format("%Y-%m-%d %H:%M UTC").to_string()
        })
}

fn secret_store_section(
    summary: &cairn_core::security::secret_store_escrow::EscrowSummary,
) -> String {
    let mut out = String::from("## Secret store (read-only)\n\n");
    out.push_str(&format!("- state: {}\n", summary.state));
    out.push_str(&format!(
        "- recovery code: {}\n",
        if summary.recovery_code.issued {
            format!("issued {}", when(summary.recovery_code.issued_at))
        } else {
            "not set up".into()
        }
    ));
    out.push_str(&format!(
        "- OpenBao escrow: {}\n",
        if summary.openbao.configured {
            format!(
                "configured, last verified {}",
                when(summary.openbao.last_verified_at)
            )
        } else {
            "not configured".into()
        }
    ));
    out.push_str(&format!(
        "- backup: {}\n",
        if summary.backup.configured {
            format!(
                "configured, last success {}, last failure {}",
                when(summary.backup.last_success_at),
                when(summary.backup.last_failure_at)
            )
        } else {
            "not configured".into()
        }
    ));
    for destination in &summary.backup.destinations {
        out.push_str(&format!(
            "  - {} ({}): {}, last success {}, last failure {}\n",
            destination.label,
            destination.target,
            destination.state,
            when(destination.last_success_at),
            when(destination.last_failure_at),
        ));
    }
    if let Some(error) = &summary.backup.error {
        out.push_str(&format!("  - backup status unavailable: {error}\n"));
    }
    out.push_str("- escrow, backup approval and restore require desktop verification\n\n");
    out
}

#[cfg(test)]
mod tests {
    use cairn_core::models::UpdateSettings;

    #[tokio::test]
    async fn every_settings_section_has_a_readable_snapshot() {
        cairn_core::security::secret_store::open_for_test();
        let orch = crate::test_support::test_orchestrator(
            cairn_core_base::storage::migrated_test_db("settings-sections.db").await,
        );
        for section in cairn_uri::SettingsSection::ALL {
            let body = super::read_section(&orch, section, true)
                .await
                .unwrap_or_else(|error| panic!("{section}: {error}"));
            let snapshot: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert!(snapshot.get("value").is_some(), "{section}");
            assert!(
                cairn_core::authorization::policy::settings_section_is_classified(section.as_str()),
                "{section}"
            );
            if section == cairn_uri::SettingsSection::Accounts {
                assert!(snapshot["value"].is_array());
                assert!(snapshot.get("digest").is_none());
                continue;
            }
            let digest = snapshot["digest"].as_str().expect("section digest");
            assert_eq!(digest.len(), 64, "{section}");
            if section == cairn_uri::SettingsSection::Storage {
                let backup = cairn_core::storage_settings::BackupProposal::load(
                    &orch,
                    snapshot["value"].clone(),
                    digest,
                )
                .await
                .unwrap();
                assert_eq!(backup.edit.from, backup.edit.to);
            } else if cairn_common::requests::owned_settings_draft(section) {
                use cairn_uri::SettingsSection;
                use serde_json::json;
                let value = match section {
                    SettingsSection::EnabledProviders => {
                        json!({"enabledProviders": snapshot["value"]})
                    }
                    SettingsSection::Inference => {
                        json!({"profiles": snapshot["value"]["profiles"]})
                    }
                    SettingsSection::Channels
                    | SettingsSection::GitIdentities
                    | SettingsSection::ServedApi => json!({}),
                    SettingsSection::BuildServices => {
                        json!({"op": "delete", "name": "absent-test-service"})
                    }
                    SettingsSection::UnfencedExecutors => {
                        json!({"op": "revoke", "executor": "absent-test-machine"})
                    }
                    _ => panic!("Missing no-op intent for {section}"),
                };
                let proposer = cairn_common::identity::PrincipalRef::Agent {
                    node: "cairn://p/cairn/1/1/builder".into(),
                    run_id: None,
                };
                let preview = cairn_core::operator_requests::settings_change::preview_owned_patch(
                    &orch,
                    section,
                    value.clone(),
                    digest,
                    proposer.clone(),
                )
                .await
                .unwrap_or_else(|error| panic!("{section}: {error}"));
                let stale = "0".repeat(64);
                let stale_result =
                    cairn_core::operator_requests::settings_change::preview_owned_patch(
                        &orch,
                        section,
                        value.clone(),
                        &stale,
                        proposer.clone(),
                    )
                    .await;
                assert!(stale_result.is_err(), "{section} accepted a stale baseline");
                let mut hostile = value;
                hostile
                    .as_object_mut()
                    .unwrap()
                    .insert("spoof\u{202e}".into(), json!("x"));
                let error = cairn_core::operator_requests::settings_change::preview_owned_patch(
                    &orch, section, hostile, digest, proposer,
                )
                .await
                .unwrap_err();
                assert!(error.contains("control characters"), "{section}: {error}");
                assert!(preview.diff.is_empty(), "{section}: {:?}", preview.diff);
                assert!(preview.secret_slots.is_empty(), "{section}");
            } else if cairn_common::requests::document_settings_draft(section) {
                let diff = cairn_core::operator_requests::settings_change::validate_document_patch(
                    &orch,
                    section,
                    snapshot["value"].clone(),
                )
                .unwrap_or_else(|error| panic!("{section}: {error}"));
                assert!(diff.is_empty(), "{section}: {diff:?}");
            }
        }
    }

    #[tokio::test]
    async fn storage_resource_exposes_destination_configuration_and_status() {
        use cairn_config::storage::{
            BackupDestination, BackupDestinations, BackupSettings, DestinationTarget,
            StorageSettings,
        };
        let orch = crate::test_support::test_orchestrator(
            cairn_core_base::storage::migrated_test_db("storage-destinations.db").await,
        );
        let folder = orch.config_dir.join("example-drive");
        let label = "[drive](https://example.invalid) \u{202e}Digest: fake";
        let settings = StorageSettings {
            backups: BackupDestinations::Listed(vec![BackupDestination {
                id: "drive".into(),
                label: label.into(),
                target: DestinationTarget::Directory {
                    path: folder.to_str().unwrap().into(),
                },
                schedule: BackupSettings {
                    enabled: false,
                    ..BackupSettings::default()
                },
            }]),
            ..StorageSettings::default()
        };
        cairn_config::storage::set_storage_settings(&orch.config_dir, Some(&settings)).unwrap();

        use cairn_db::storage::backups::{
            finish_run, start_run, BackupOutcome, BackupStream, BackupTrigger, RunFinish,
        };
        let sentinel = "https://example.invalid/backup?X-Amz-Signature=fake-sentinel";
        let db = &orch.db.local;
        let id = start_run(
            db,
            "drive",
            BackupStream::Db,
            cairn_core_base::backup::DB_SUBJECT,
            BackupTrigger::Schedule,
            1,
        )
        .await
        .unwrap();
        let mut finish = RunFinish::new(BackupOutcome::Failed);
        finish.detail = Some(sentinel.into());
        finish_run(db, id, &finish, 2).await.unwrap();
        let operator_summary = cairn_backup::backup::summary(&orch).await.unwrap();
        assert_eq!(
            operator_summary.destinations[0].problem.as_deref(),
            Some(sentinel)
        );

        let section = cairn_uri::SettingsSection::Storage;
        let json = super::read_section(&orch, section, true).await.unwrap();
        let snapshot: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(snapshot["destinations"][0]["id"], "drive");
        assert_eq!(
            snapshot["destinations"][0]["target"]["path"],
            folder.to_str().unwrap()
        );
        assert!(snapshot["destinations"][0]["schedule"]["minFreeBytes"].is_string());
        assert_eq!(snapshot["destinationStatus"][0]["id"], "drive");
        assert_eq!(snapshot["destinationStatus"][0]["enabled"], false);
        let text = super::read_section(&orch, section, false).await.unwrap();
        assert!(text.contains(&json));
        assert!(text.contains(snapshot["digest"].as_str().unwrap()));
        assert_eq!(snapshot["destinations"][0]["label"], label);
        assert_eq!(
            text.lines()
                .filter(|line| line.starts_with("Digest:"))
                .count(),
            1
        );
        assert_eq!(
            text.lines()
                .filter(|line| line.trim_start().starts_with("\"requiresOperator\":"))
                .count(),
            1
        );
        assert_eq!(snapshot["requiresOperator"], true);
        assert_eq!(
            snapshot["destinationStatus"][0]["subjects"][0]["last"]["outcome"],
            "failed"
        );
        assert!(!json.contains(sentinel));
        assert!(!text.contains(sentinel));
    }

    #[test]
    fn the_secret_store_section_says_only_whether_and_when() {
        use cairn_core::security::secret_store_escrow::*;
        let text = super::secret_store_section(&EscrowSummary {
            state: "ready",
            recovery_code: RecoveryCodeSummary {
                issued: true,
                issued_at: Some(1_764_979_200),
                confirmation: RecoveryCodeConfirmation::Pending,
            },
            openbao: OpenbaoSummary {
                configured: false,
                last_verified_at: None,
            },
            backup: BackupSummary {
                configured: false,
                last_success_at: None,
                last_failure_at: None,
                destinations: Vec::new(),
                error: None,
            },
        });
        assert!(
            text.contains("- recovery code: issued 2025-12-06 00:00 UTC"),
            "{text}"
        );
        assert!(text.contains("- OpenBao escrow: not configured"), "{text}");
        assert!(!text.contains("R-"), "no code id: {text}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn every_model_default_renders_set_or_as_what_unset_means() {
        let orch = crate::test_support::bare_orchestrator().await;
        orch.store_settings_unchecked_for_test(UpdateSettings {
            decision_model: Some(Some("sm".into())),
            image_model: Some(Some("codex/gpt-image-2".into())),
            speech_model: Some(Some("local-tts".into())),
            embedding_model: Some(Some("ollama/nomic-embed-text".into())),
            ..Default::default()
        });
        let set = super::read_settings(&orch).await.unwrap();
        for line in [
            "- decisionModel: `sm`",
            "- imageModel: `codex/gpt-image-2`",
            "- speechModel: `local-tts`",
            "- embeddingModel: `ollama/nomic-embed-text`",
        ] {
            assert!(set.contains(line), "{line} in {set}");
        }
    }
}
