use cairn_uri::CairnResource;

use super::super::build_failure;
use super::append_payload;
use crate::channels::check_send_length;
use cairn_common::contract::ChangeItem;
use cairn_core::channels::{agent_message, provider_notify_fit, ConversationProvider};
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::values::ResourceMutationResult;

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let provider = match (resource, item.mode) {
        (CairnResource::Operator, ChangeMode::Append) => None,
        (CairnResource::OperatorTransport { provider }, ChangeMode::Append) => {
            Some(provider.as_str())
        }
        _ => return Ok(None),
    };
    let payload = append_payload(index, item)?;
    send(orch, request, provider, payload, dry_run)
        .await
        .map(Some)
        .map_err(|error| build_failure(index, item, error))
}

fn transport_fit(provider: ConversationProvider, header: &str, body: &str) -> Result<(), String> {
    let (overflow, limit) =
        provider_notify_fit(provider.id(), header, body).unwrap_or_else(|| match provider {
            ConversationProvider::Telegram => {
                let limit = cairn_channels::telegram::TELEGRAM_TEXT_LIMIT;
                (
                    cairn_channels::telegram::notify_overflow(header, body),
                    Some(limit),
                )
            }
            ConversationProvider::IMessage => (0, None),
        });
    check_send_length(provider.id(), overflow, limit)
}

async fn send(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    provider: Option<&str>,
    payload: &serde_json::Value,
    dry_run: bool,
) -> Result<String, String> {
    if request.is_desktop_operator()
        || request.run_id.as_deref().is_none_or(str::is_empty)
        || request.speaks_for_no_run()
    {
        return Err("Refused: a message to the operator is sent by a live thread or issue node, and this request speaks for no run.".to_string());
    }
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request)
        .await
        .map_err(|error| {
            format!("Only a live agent node may send the operator a message: {error}")
        })?;
    let content = payload
        .get("content")
        .and_then(serde_json::Value::as_str)
        .filter(|content| !content.trim().is_empty())
        .ok_or("payload.content must be a non-empty string")?;
    if let Some(line) = super::threads::child_reporting_line(orch, request).await? {
        if dry_run {
            return Ok(format!(
                "Would send this message to your parent {}, not to the operator.",
                line.parent
            ));
        }
        let message = format!(
            "Message for the operator from your child thread {}, delivered to you instead (tenet 1510):\n\n{content}",
            line.child
        );
        let uri = line.send_to_parent(orch, request, &message).await?;
        return Ok(format!(
            "The operator was not told. A child thread reports to its parent (tenet 1510), so this message went to your parent {} as {uri} instead.",
            line.parent
        ));
    }

    let provider = ConversationProvider::ALL
        .into_iter()
        .find(|candidate| Some(candidate.id()) == provider)
        .ok_or("Choose a transport: append {content} to cairn://operator/imessage or cairn://operator/telegram.")?;
    let destination = crate::operator::destination(orch, provider);
    if !destination.enabled {
        return Err(format!(
            "{} is disabled in Settings > Channels.",
            provider.display_name()
        ));
    }
    let address = destination.address.map_err(|error| {
        format!(
            "Configure the operator's {} destination in Settings > Channels: {error}",
            provider.display_name()
        )
    })?;
    transport_fit(
        provider,
        &agent_message::context_header(&agent.home),
        content,
    )?;
    let target = format!("cairn://operator/{}", provider.id());
    if dry_run {
        return Ok(format!(
            "Would queue a message at {target} as {}.",
            agent.home
        ));
    }
    let id = agent_message::enqueue(
        &orch.db.local,
        &address,
        &agent.home,
        Some(&agent.job_id),
        content,
        None,
    )
    .await?;
    Ok(format!("Queued message {id} at {target}."))
}

#[cfg(test)]
mod tests {
    use super::super::dispatch_resource_change;
    use super::agent_message;
    use cairn_common::contract::ChangeItem;
    use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
    use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::{CapturingEmitter, TestServicesBuilder};
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use std::sync::Arc;

    const SETTINGS: &str = "channels:\n  imessage:\n    enabled: true\n    to: '+15551234567'\n  telegram:\n    enabled: true\n    chatId: '-100'\n";

    async fn orchestrator() -> Orchestrator {
        orchestrator_capturing().await.0
    }

    async fn orchestrator_capturing() -> (Orchestrator, Arc<CapturingEmitter>) {
        let general_id = format!("operator-general-{}", uuid::Uuid::new_v4());
        let other_id = format!("operator-other-{}", uuid::Uuid::new_v4());
        let emitter = Arc::new(CapturingEmitter::new());
        let dir = tempfile::tempdir().unwrap().keep();
        let local = LocalDb::open_migrated_for_test(dir.join("t.db"))
            .await
            .unwrap();
        local
            .execute_script(format!(
                "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
                 INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
                 VALUES ('p','w','P','prj','/tmp/p',1,1);
                 INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
                 VALUES ('{general_id}', 'p', 'general', 'active', 1, 1),
                        ('{other_id}', 'p', 'other', 'active', 1, 1);",
            ))
            .await
            .unwrap();
        for (thread, run) in [
            (general_id.as_str(), "r-live"),
            (other_id.as_str(), "r-other"),
        ] {
            local
                .execute(
                    "INSERT INTO thread_intent(thread_id, id) VALUES (?1, 1)",
                    (thread,),
                )
                .await
                .unwrap();
            let session = cairn_core::threads::ensure_thread_session(&local, thread)
                .await
                .unwrap();
            local
                .execute_script(format!(
                    "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
                     VALUES ('{run}', 'p', '{session}', 'live', 1, 1);"
                ))
                .await
                .unwrap();
        }
        let config_dir = dir.join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        std::fs::write(
            cairn_core::config::settings::get_settings_path(&config_dir),
            SETTINGS,
        )
        .unwrap();
        let search = Arc::new(SearchIndex::open_or_create(dir.join("search")).unwrap());
        let orch = OrchestratorBuilder::new(
            Arc::new(DbState::new(Arc::new(local), search)),
            Arc::new(
                TestServicesBuilder::new()
                    .with_emitter(emitter.clone())
                    .build(),
            ),
            config_dir,
            crate::test_support::test_surface_ports(),
        )
        .build();
        (orch, emitter)
    }

    fn request(run_id: Option<&str>) -> McpCallbackRequest {
        McpCallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp".to_string(),
            run_id: run_id.map(str::to_string),
            tool: "change".to_string(),
            payload: serde_json::json!({}),
            tool_use_id: None,
            origin: None,
        }
    }

    async fn send(orch: &Orchestrator, target: &str, content: &str) -> Result<String, String> {
        let item = ChangeItem {
            target: target.into(),
            mode: ChangeMode::Append,
            payload: Some(serde_json::json!({"content": content})),
        };
        dispatch_resource_change(orch, &request(Some("r-live")), 0, &item, false)
            .await
            .map(|applied| applied.summary)
            .map_err(|failure| failure.error)
    }

    #[tokio::test]
    #[serial_test::serial(operator_presence)]
    async fn the_operator_page_leads_with_presence_and_a_transport_page_omits_it() {
        use cairn_core::channels::{
            report_desktop_presence, report_external_presence, ExternalPresence,
        };
        let orch = orchestrator().await;
        report_desktop_presence(5, true);
        report_external_presence("home-assistant", ExternalPresence::Present, None).unwrap();
        let page = crate::channels::operator_read(&orch, "cairn://operator")
            .await
            .unwrap();
        let transport = crate::channels::operator_read(&orch, "cairn://operator/imessage")
            .await
            .unwrap();
        report_external_presence("home-assistant", ExternalPresence::Unknown, None).unwrap();

        let presence = page
            .find("\n- presence: at desk (screen locked) · home-assistant\n")
            .unwrap_or_else(|| panic!("{page}"));
        assert!(presence < page.find("\n## ").unwrap(), "{page}");
        assert!(!transport.contains("- presence:"), "{transport}");
    }

    #[tokio::test]
    async fn the_operator_page_names_the_transport_its_reader_should_use() {
        use cairn_core::channels::preferred_transport::save_as_operator;
        use cairn_core::channels::ConversationProvider::{IMessage, Telegram};
        use cairn_core::internal::resource_support::paging::ReadLimits;

        cairn_core::security::secret_store::open_for_test();
        let orch = orchestrator().await;
        let db = &orch.db.local;
        db.execute_script(
            "INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES ('q','w','Q','elsewhere','/tmp/q',1,1);
             INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
             VALUES ('preferred-elsewhere', 'q', 'general', 'active', 1, 1);
             INSERT INTO thread_intent(thread_id, id) VALUES ('preferred-elsewhere', 1);",
        )
        .await
        .unwrap();
        let session = cairn_core::threads::ensure_thread_session(db, "preferred-elsewhere")
            .await
            .unwrap();
        db.execute_script(format!(
            "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
             VALUES ('r-elsewhere', 'q', '{session}', 'live', 1, 1);"
        ))
        .await
        .unwrap();
        let line = |run: Option<&'static str>| {
            let orch = orch.clone();
            async move {
                let page = match run {
                    Some(run) => {
                        let reader = request(Some(run));
                        let limits = ReadLimits::for_request(&reader);
                        crate::operator::render_operator(&orch, &reader, &[], limits).await
                    }
                    None => crate::channels::operator_read(&orch, "cairn://operator").await,
                }
                .unwrap();
                page.lines()
                    .find(|line| line.starts_with("- preferred transport:"))
                    .unwrap_or_else(|| panic!("{page}"))
                    .to_string()
            }
        };
        for reader in [None, Some("r-live")] {
            assert_eq!(line(reader).await, "- preferred transport: none set");
        }

        save_as_operator(&orch, None, Some(IMessage)).await.unwrap();
        save_as_operator(&orch, Some("p"), Some(Telegram))
            .await
            .unwrap();
        let default =
            "- preferred transport: iMessage · cairn://operator/imessage · workspace default";
        let own = "- preferred transport: Telegram · cairn://operator/telegram · project override";
        for (reader, expected) in [
            (None, default),
            (Some("r-elsewhere"), default),
            (Some("r-live"), own),
        ] {
            assert_eq!(
                line(reader).await,
                format!("{expected} · not ready: dead: channel is not running")
            );
        }

        for (telegram, problem) in [
            ("enabled: false\n    chatId: '-100'", "disabled"),
            ("enabled: true", "no valid operator destination"),
        ] {
            std::fs::write(
                cairn_core::config::settings::get_settings_path(&orch.config_dir),
                format!(
                    "channels:\n  imessage:\n    enabled: true\n    to: '+15551234567'\n  telegram:\n    {telegram}\n"
                ),
            )
            .unwrap();
            assert_eq!(
                line(Some("r-live")).await,
                format!("{own} · not ready: {problem}")
            );
            assert!(send(&orch, "cairn://operator/imessage", "still here")
                .await
                .unwrap()
                .starts_with("Queued message "));
        }
    }

    #[tokio::test]
    async fn direct_appends_queue_plain_text_without_purpose_settings() {
        let orch = orchestrator().await;
        let content = "x".repeat(500);
        for provider in ["imessage", "telegram"] {
            let target = format!("cairn://operator/{provider}");
            let summary = send(&orch, &target, &content).await.unwrap();
            assert!(summary.starts_with("Queued message "), "{summary}");
            let row = orch.db.local.query_opt_text(
                "SELECT rendered_text FROM channel_outbound WHERE channel = ?1 AND kind = 'message' AND status = 'pending'",
                (provider,),
            ).await.unwrap();
            assert_eq!(row.as_deref(), Some(content.as_str()));
        }
        let error = send(&orch, "cairn://operator/telegram", &"x".repeat(4097))
            .await
            .unwrap_err();
        assert!(error.contains("4096-character"), "{error}");
        let address = cairn_core::channels::ConversationAddress::imessage("+15551234567").unwrap();
        let other = "cairn://p/prj/t/other";
        agent_message::enqueue(
            &orch.db.local,
            &address,
            other,
            None,
            "another agent's text",
            None,
        )
        .await
        .unwrap();
        let general = "cairn://p/prj/t/general";
        let typed_body = "addressed directly to general";
        for (id, home, text, addressed_by) in [
            (
                "incoming-general",
                general,
                "reply to general",
                "recent:outbound",
            ),
            ("incoming-other", other, "reply to other", "recent:outbound"),
            ("incoming-typed", general, typed_body, "@prj/general"),
        ] {
            cairn_core::channels::ledger::insert_inbound(
                &orch.db.local,
                &cairn_core::channels::ledger::InboundRecord {
                    id: id.into(),
                    channel: "imessage".into(),
                    provider_guid: None,
                    sender: "operator".into(),
                    text: text.into(),
                    received_at: chrono::Utc::now().timestamp_millis(),
                    rejection_reason: None,
                    acknowledged_at: None,
                    conversation: Some("imessage:apple-id@example.test".into()),
                    target_uri: Some(home.into()),
                    binding_kind: None,
                    addressed_by: Some(addressed_by.into()),
                    message_guid: None,
                },
            )
            .await
            .unwrap();
        }
        let reader = request(Some("r-live"));
        let history = crate::operator::render_transport(
            &orch,
            &reader,
            "imessage",
            &[],
            cairn_core_base::resource_support::paging::ReadLimits::for_request(&reader),
        )
        .await
        .unwrap();
        assert!(
            history.contains(&content)
                && history.contains("reply to general")
                && history.contains(typed_body),
            "{history}"
        );
        assert!(
            !history.contains("another agent's text") && !history.contains("reply to other"),
            "{history}"
        );
        let other_reader = request(Some("r-other"));
        let other_history = crate::operator::render_transport(
            &orch,
            &other_reader,
            "imessage",
            &[],
            cairn_core_base::resource_support::paging::ReadLimits::for_request(&other_reader),
        )
        .await
        .unwrap();
        assert!(other_history.contains("reply to other"), "{other_history}");
        assert!(!other_history.contains(typed_body), "{other_history}");

        let desktop_history = crate::channels::operator_read(&orch, "cairn://operator/imessage")
            .await
            .unwrap();
        assert!(
            desktop_history.contains("another agent's text")
                && desktop_history.contains("reply to other")
                && desktop_history.contains(typed_body),
            "{desktop_history}"
        );
        let error = send(&orch, "cairn://operator", "choose a transport")
            .await
            .unwrap_err();
        assert!(error.contains("cairn://operator/imessage"), "{error}");
    }
}
