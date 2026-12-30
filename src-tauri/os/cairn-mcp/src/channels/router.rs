use std::{sync::Arc, time::Duration};

use cairn_core::channels::{
    agent_message, ledger, submission, ChannelHealth, ChannelProvider, ChannelSendError,
    InboundEvent, OutboundMessage,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::routes::RouteFact;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use cairn_uri::parse_uri;
use uuid::Uuid;

const RETRY_BASE: Duration = Duration::from_secs(5);
const RETRY_CAP: Duration = Duration::from_secs(5 * 60);
const DELIVERY_BATCH: i64 = 100;
const DELIVERY_POLL: Duration = Duration::from_secs(60);

fn leading_mention(text: &str) -> Option<(&str, &str)> {
    let text = text.trim_start();
    let end = text.find(char::is_whitespace).unwrap_or(text.len());
    let token = &text[..end];
    let mention = token.strip_suffix([':', ',']).unwrap_or(token);
    mention
        .starts_with('@')
        .then(|| (mention, text[end..].trim_start()))
}

fn names_thread(mention: &str) -> bool {
    mention.contains('/')
}

fn channel_sender_name(provider_id: &str) -> String {
    format!("operator via {provider_id}")
}
fn canonical_inbound_conversation(conversation: &str) -> String {
    conversation
        .parse::<cairn_core::channels::ConversationAddress>()
        .map(|address| address.to_string())
        .unwrap_or_else(|_| conversation.to_string())
}
tokio::task_local! {
    static INBOUND_MESSAGE_GUID: Option<String>;
}

fn inbound_message_guid() -> Option<String> {
    INBOUND_MESSAGE_GUID.try_with(Clone::clone).ok().flatten()
}

struct AdmittedMessage<'a> {
    conversation: &'a str,
    sender: &'a str,
    text: &'a str,
    target_uri: String,
    project_key: String,
    reply_of: Option<String>,
    addressed_by: Option<ledger::InboundAddress>,
}

struct ChannelRouter {
    orch: Orchestrator,
    provider: Arc<dyn ChannelProvider>,
    provider_id: &'static str,
}

impl ChannelRouter {
    fn ledger(&self) -> &LocalDb {
        &self.orch.db.local
    }

    async fn deliver_message(&self, record: ledger::OutboundRecord) -> Result<(), String> {
        let now = chrono::Utc::now().timestamp_millis();
        let Some(sender) = agent_message::outbound_sender(self.ledger(), &record).await? else {
            ledger::expire_undeliverable(
                self.ledger(),
                &record.id,
                "message has no sender to attribute",
                now,
            )
            .await?;
            return Ok(());
        };
        let claimed = match record.status.as_str() {
            "pending" => ledger::begin_delivery(self.ledger(), &record.id, now).await?,
            "failed" => {
                ledger::begin_retry_delivery(self.ledger(), &record.id, now, ledger::MAX_ATTEMPTS)
                    .await?
            }
            _ => false,
        };
        if !claimed {
            return Ok(());
        }
        let outcome = self
            .provider
            .send(&OutboundMessage {
                conversation: record.conversation,
                text: record.rendered_text,
                context_header: agent_message::context_header(&sender.home),
                reply_to: record.reply_to_guid,
            })
            .await;
        let now = chrono::Utc::now().timestamp_millis();
        match outcome {
            Ok(sent) => {
                ledger::mark_sent(self.ledger(), &record.id, &sent.primary_guid, now).await?;
            }
            Err(error) => {
                let backoff = (RETRY_BASE * (1 << record.attempts.clamp(0, 16))).min(RETRY_CAP);
                ledger::mark_failed(
                    self.ledger(),
                    &record.id,
                    &error.to_string(),
                    now,
                    matches!(error, ChannelSendError::Retryable(_))
                        .then_some(now + backoff.as_millis() as i64),
                )
                .await?;
                log::warn!("channel delivery {} failed: {error}", record.id);
            }
        }
        Ok(())
    }

    async fn deliver_pending(&self) -> Result<Duration, String> {
        if matches!(self.provider.health(), ChannelHealth::Unavailable { .. }) {
            return Ok(RETRY_BASE);
        }
        let now = chrono::Utc::now().timestamp_millis();
        let due =
            ledger::list_due_messages(self.ledger(), self.provider_id, now, DELIVERY_BATCH).await?;
        let more = due.len() == DELIVERY_BATCH as usize;
        for record in due {
            let id = record.id.clone();
            if let Err(error) = self.deliver_message(record).await {
                log::warn!("channel message {id} could not be processed: {error}");
            }
        }
        if more {
            return Ok(Duration::from_secs(1));
        }
        let retry =
            ledger::next_message_retry_at(self.ledger(), self.provider_id, ledger::MAX_ATTEMPTS)
                .await?;
        let now = chrono::Utc::now().timestamp_millis();
        Ok(retry.map_or(DELIVERY_POLL, |at| {
            Duration::from_millis(at.saturating_sub(now).max(1000) as u64).min(DELIVERY_POLL)
        }))
    }

    async fn append_to_thread(
        &self,
        db: &LocalDb,
        thread_id: &str,
        text: &str,
    ) -> Result<(), String> {
        cairn_core::messages::delivery::append_thread_message(
            &self.orch,
            db,
            thread_id,
            cairn_core::messages::delivery::ThreadSender::from_parts(
                None,
                &channel_sender_name(self.provider_id),
            ),
            text,
            cairn_core::messages::queued::DeliveryUrgency::Steer,
        )
        .await
        .map(|_| ())
    }
    async fn admit_message(&self, message: AdmittedMessage<'_>) {
        let conversation = canonical_inbound_conversation(message.conversation);
        let message = AdmittedMessage {
            conversation: &conversation,
            ..message
        };
        let id = Uuid::new_v4().to_string();
        let received_at = chrono::Utc::now().timestamp_millis();
        if let Err(error) = ledger::insert_inbound(
            &self.orch.db.local,
            &ledger::InboundRecord {
                id: id.clone(),
                channel: self.provider_id.into(),
                provider_guid: None,
                sender: message.sender.into(),
                text: message.text.into(),
                received_at,
                rejection_reason: None,
                acknowledged_at: None,
                conversation: Some(message.conversation.into()),
                target_uri: Some(message.target_uri.clone()),
                binding_kind: Some("none".into()),
                addressed_by: message
                    .addressed_by
                    .as_ref()
                    .map(ledger::InboundAddress::token),
                message_guid: inbound_message_guid(),
            },
        )
        .await
        {
            log::warn!(
                "could not record admitted {} message in {}: {error}",
                self.provider_id,
                message.conversation
            );
            return;
        }
        let _ = self.orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table":"channel_inbound","action":"insert"}),
        );
        if let Err(error) = self.mint_channel_message(&id, received_at, &message).await {
            log::warn!(
                "could not mint channel_message {id} from {}: {error}",
                message.conversation
            );
        }
    }

    async fn mint_channel_message(
        &self,
        id: &str,
        received_at: i64,
        message: &AdmittedMessage<'_>,
    ) -> Result<(), String> {
        let project_id = self
            .orch
            .db
            .for_project(&message.project_key)
            .await
            .query_opt_text(
                "SELECT id FROM projects WHERE lower(key) = ?1",
                params![message.project_key.clone()],
            )
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("no project with key {}", message.project_key))?;
        let provider = self
            .provider_id
            .parse::<cairn_core::channels::ConversationProvider>()
            .map_err(|error| error.to_string())?;
        let title =
            cairn_core::channels::titles::conversation_title(provider, message.conversation).await;
        let conversation_label = cairn_core::channels::label::conversation_label(
            provider,
            message.conversation,
            title.as_deref(),
        );
        let record_ref =
            cairn_core::channels::label::conversation_uri(provider, message.conversation)
                .unwrap_or_else(|| cairn_core::channels::label::provider_uri(provider));
        let mut fields = std::collections::BTreeMap::from([
            (
                "conversationLabel".to_string(),
                serde_json::json!(conversation_label),
            ),
            (
                "senderLabel".to_string(),
                serde_json::json!(cairn_core::channels::label::sender_label(
                    cairn_core::channels::label::Sender::Operator
                )),
            ),
            (
                "project".to_string(),
                serde_json::json!(message.project_key),
            ),
            ("provider".to_string(), serde_json::json!(self.provider_id)),
            (
                "conversation".to_string(),
                serde_json::json!(message.conversation),
            ),
            ("sender".to_string(), serde_json::json!(message.sender)),
            ("receivedAt".to_string(), serde_json::json!(received_at)),
            ("bindingKind".to_string(), serde_json::json!("none")),
            ("target".to_string(), serde_json::json!(message.target_uri)),
            ("addressed".to_string(), serde_json::json!(true)),
            ("text".to_string(), serde_json::json!(message.text)),
        ]);
        if let Some(reply_of) = &message.reply_of {
            fields.insert("replyOf".to_string(), serde_json::json!(reply_of));
        }
        if let Some(addressed_by) = &message.addressed_by {
            fields.insert(
                "addressedBy".to_string(),
                serde_json::json!(addressed_by.token()),
            );
        }
        let origin = match cairn_core::routes::installation_machine_origin(&self.orch) {
            Ok(origin) => Some(origin),
            Err(error) => {
                log::warn!("channel_message {id} minted without an origin: {error}");
                None
            }
        };
        cairn_core::routes::mint(
            &self.orch,
            cairn_core::routes::Mint {
                fact: RouteFact {
                    source: "channel_message".into(),
                    identity: format!("channel-message:{id}"),
                    summary: None,
                    fields,
                    origin,
                    route_provenance: None,
                },
                record_ref,
                record_id: Some(id.to_string()),
                project_id: Some(&project_id),
                presence: cairn_core::routes::log::operator_presence().await,
                actor_job_id: None,
            },
        )
        .await
        .map(|_| ())
    }

    async fn handle_inbound(&self, event: InboundEvent) -> Result<(), String> {
        INBOUND_MESSAGE_GUID
            .scope(
                match &event {
                    InboundEvent::Reply { message_guid, .. }
                    | InboundEvent::Bare { message_guid, .. }
                    | InboundEvent::Rejected { message_guid, .. } => message_guid.clone(),
                },
                async {
                    match event {
                        InboundEvent::Reply {
                            bound_guid,
                            conversation,
                            sender,
                            text,
                            ..
                        } => {
                            self.route_text(Some(&bound_guid), &conversation, &sender, &text)
                                .await
                        }
                        InboundEvent::Bare {
                            conversation,
                            sender,
                            text,
                            ..
                        } => self.route_text(None, &conversation, &sender, &text).await,
                        InboundEvent::Rejected {
                            conversation,
                            sender,
                            text,
                            ..
                        } => {
                            self.store_rejected(&conversation, &sender, &text, "allowlist")
                                .await
                        }
                    }
                },
            )
            .await
    }

    async fn route_text(
        &self,
        guid: Option<&str>,
        conversation: &str,
        sender: &str,
        text: &str,
    ) -> Result<(), String> {
        if let Some((mention, body)) = leading_mention(text) {
            if names_thread(mention)
                || self
                    .project_id(&cairn_uri::canonical_project(&mention[1..]))
                    .await?
                    .is_some()
            {
                return self
                    .deliver_typed_thread(conversation, sender, text, mention, body)
                    .await;
            }
        }
        let replied_to = match guid {
            Some(guid) => {
                ledger::intentional_send_by_guid(self.ledger(), self.provider_id, guid).await?
            }
            None => None,
        };
        let addressed = replied_to.is_some();
        let outbound = match replied_to {
            Some(record) => Some(record),
            None => ledger::latest_intentional_send(self.ledger(), self.provider_id).await?,
        };
        if let Some(record) = outbound {
            let outbound = record.id.clone();
            let addressed_by = if addressed {
                ledger::InboundAddress::Reply { outbound }
            } else {
                ledger::InboundAddress::RecentOperatorMessage { outbound }
            };
            return self
                .deliver_reply(record, conversation, sender, text, addressed_by)
                .await;
        }
        if let Some(project) = cairn_core::channels::default_project::configured(&self.orch) {
            if let Some(thread) =
                cairn_core::channels::default_project::fallback_thread(&self.orch, &project).await?
            {
                let db = self.orch.db.for_project(&project).await;
                self.append_to_thread(&db, &thread.thread_id, text).await?;
                self.admit_message(AdmittedMessage {
                    conversation,
                    sender,
                    text,
                    target_uri: thread.uri,
                    project_key: project.clone(),
                    reply_of: None,
                    addressed_by: Some(ledger::InboundAddress::DefaultProject { project }),
                })
                .await;
                return Ok(());
            }
        }
        self.store_rejected(conversation, sender, text, "no_default_thread")
            .await?;
        self.send_notice(
            conversation,
            "No agent has messaged you on this transport yet.",
        )
        .await
    }

    async fn project_id(&self, key: &str) -> Result<Option<String>, String> {
        self.ledger()
            .query_opt_text("SELECT id FROM projects WHERE key = ?1", params![key])
            .await
            .map_err(|error| error.to_string())
    }

    async fn try_deliver_typed_thread(
        &self,
        conversation: &str,
        sender: &str,
        mention: &str,
        body: &str,
    ) -> Result<bool, String> {
        let address = &mention[1..];
        let to_root = !names_thread(mention);
        let target = if to_root {
            Some((
                cairn_uri::canonical_project(address),
                cairn_uri::ThreadHome::top(cairn_uri::thread_name::ROOT_THREAD_NAME),
            ))
        } else {
            cairn_uri::parse_thread_mention(address)
        };
        let Some((project, home)) = target else {
            return Ok(false);
        };
        let db = self.ledger();
        let Some(project_id) = self.project_id(&project).await? else {
            return Ok(false);
        };
        let Some(thread) =
            cairn_core_base::threads::address::active_thread_in_project(db, &project_id, &home)
                .await
                .map_err(|error| error.to_string())?
                .filter(|thread| !to_root || thread.via_alias.is_none())
        else {
            return Ok(false);
        };
        self.append_to_thread(db, &thread.thread_id, body).await?;
        self.admit_message(AdmittedMessage {
            conversation,
            sender,
            text: body,
            target_uri: cairn_uri::build_thread_uri(&project, &thread.canonical_home),
            project_key: project,
            reply_of: None,
            addressed_by: Some(ledger::InboundAddress::Typed(mention.into())),
        })
        .await;
        Ok(true)
    }

    async fn deliver_typed_thread(
        &self,
        conversation: &str,
        sender: &str,
        text: &str,
        mention: &str,
        body: &str,
    ) -> Result<(), String> {
        let (reason, notice) = if body.is_empty() {
            (
                "empty_addressed_message",
                format!("Include a message after {mention}."),
            )
        } else {
            match self
                .try_deliver_typed_thread(conversation, sender, mention, body)
                .await
            {
                Ok(true) => return Ok(()),
                Ok(false) => (
                    "unknown_target",
                    format!(
                        "No open {} found for {mention}. Your text is saved in Cairn.",
                        if names_thread(mention) {
                            "thread"
                        } else {
                            "root thread"
                        }
                    ),
                ),
                Err(error) => {
                    log::warn!("channel message to {mention} was not delivered: {error}");
                    (
                        "target_unreachable",
                        format!(
                            "I couldn't deliver your message to {mention}. Your text is saved in Cairn."
                        ),
                    )
                }
            }
        };
        self.store_rejected(conversation, sender, text, reason)
            .await?;
        self.send_notice(conversation, &notice).await
    }

    async fn deliver_reply(
        &self,
        record: ledger::OutboundRecord,
        conversation: &str,
        sender: &str,
        text: &str,
        addressed_by: ledger::InboundAddress,
    ) -> Result<(), String> {
        let attribution = agent_message::outbound_sender(self.ledger(), &record).await;
        let result = match &attribution {
            Ok(Some(attribution)) => {
                self.deliver_to_sender(
                    &record,
                    attribution,
                    conversation,
                    sender,
                    text,
                    addressed_by,
                )
                .await
            }
            Ok(None) => Err(format!("message {} has no sender home", record.id)),
            Err(error) => Err(error.clone()),
        };
        if let Err(error) = result {
            log::warn!(
                "channel reply to outbound {} was not delivered: {error}",
                record.id
            );
            self.store_rejected(conversation, sender, text, "sender_unreachable")
                .await?;
            let recipient = attribution
                .as_ref()
                .ok()
                .and_then(Option::as_ref)
                .map_or("the agent who sent the message", |sender| {
                    sender.home.as_str()
                });
            self.send_notice(
                conversation,
                &format!(
                    "I couldn't deliver your message to {recipient}. Your text is saved in Cairn."
                ),
            )
            .await?;
        }
        Ok(())
    }

    async fn deliver_to_sender(
        &self,
        record: &ledger::OutboundRecord,
        attribution: &agent_message::Sender,
        conversation: &str,
        sender: &str,
        text: &str,
        addressed_by: ledger::InboundAddress,
    ) -> Result<(), String> {
        let home = attribution.home.as_str();
        let resource = parse_uri(home)
            .ok_or_else(|| format!("message {} has an invalid sender home", record.id))?;
        let project_key = resource
            .project()
            .map(cairn_uri::canonical_project)
            .ok_or_else(|| format!("message {} has no sender project", record.id))?;
        if let Some((_, thread)) = cairn_uri::thread_root(&resource) {
            let db = self.orch.db.for_project(&project_key).await;
            let id =
                cairn_core_base::threads::address::thread_id_by_home(&db, &project_key, &thread)
                    .await
                    .map_err(|error| error.to_string())?
                    .ok_or_else(|| format!("sender thread {home} no longer exists"))?;
            self.append_to_thread(&db, &id, text).await?;
        } else {
            let job_id = attribution
                .job_id
                .clone()
                .ok_or_else(|| format!("message {} has no sender node", record.id))?;
            let attributed = cairn_attention::message_render::render_unstored_direct_message(
                &channel_sender_name(self.provider_id),
                text,
                Some(home),
            );
            let orch = self.orch.clone();
            tokio::task::spawn_blocking(move || {
                let operator = cairn_common::identity::PrincipalRef::Machine {
                    device_id: orch.anon_device_manager.device_id().to_string(),
                };
                cairn_core::execution::jobs::continue_job_or_enqueue_as_operator(
                    &orch,
                    &job_id,
                    Some(&attributed),
                    None,
                    None,
                    &operator,
                )
                .map(|_| ())
            })
            .await
            .map_err(|error| error.to_string())??;
        }
        self.admit_message(AdmittedMessage {
            conversation,
            sender,
            text,
            target_uri: home.into(),
            project_key,
            reply_of: Some(record.id.clone()),
            addressed_by: Some(addressed_by),
        })
        .await;
        Ok(())
    }

    async fn store_rejected(
        &self,
        conversation: &str,
        sender: &str,
        text: &str,
        reason: &str,
    ) -> Result<(), String> {
        let db = &self.orch.db.local;
        let id = Uuid::new_v4().to_string();
        ledger::insert_inbound(
            db,
            &ledger::InboundRecord {
                id,
                channel: self.provider_id.into(),
                provider_guid: None,
                sender: sender.into(),
                text: text.into(),
                received_at: chrono::Utc::now().timestamp_millis(),
                rejection_reason: Some(reason.into()),
                acknowledged_at: None,
                conversation: Some(canonical_inbound_conversation(conversation)),
                target_uri: None,
                binding_kind: None,
                addressed_by: None,
                message_guid: inbound_message_guid(),
            },
        )
        .await?;
        let _ = self.orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table":"channel_inbound","action":"insert"}),
        );
        Ok(())
    }

    async fn send_notice(&self, conversation: &str, text: &str) -> Result<(), String> {
        self.provider
            .send(&OutboundMessage {
                conversation: conversation.into(),
                text: text.into(),
                context_header: "[Cairn]".into(),
                reply_to: None,
            })
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
    }
}

pub(super) fn spawn(
    orch: Orchestrator,
    provider: Arc<dyn ChannelProvider>,
    provider_id: &'static str,
) -> Vec<tokio::task::JoinHandle<()>> {
    let mut events = provider.subscribe();
    let router = Arc::new(ChannelRouter {
        orch,
        provider,
        provider_id,
    });
    let wake = Arc::new(tokio::sync::Notify::new());
    submission::register(provider_id, wake.clone());
    let outbound = router.clone();
    let delivery_task = cairn_common::task::spawn(async move {
        loop {
            let delay = outbound.deliver_pending().await.unwrap_or_else(|error| {
                log::warn!("channel delivery scan failed: {error}");
                RETRY_BASE
            });
            tokio::select! {
                () = wake.notified() => {}
                () = tokio::time::sleep(delay) => {}
            }
        }
    });
    let inbound = router.clone();
    let inbound_task = cairn_common::task::spawn(async move {
        while let Some(event) = events.recv().await {
            let admitted = loop {
                if inbound.orch.quiesce.is_sealed() {
                    break None;
                }
                if let Some(admitted) = inbound.orch.quiesce.admit() {
                    break Some(admitted);
                }
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            };
            let Some(_in_flight) = admitted else {
                continue;
            };
            if let Err(error) = inbound.handle_inbound(event).await {
                log::warn!("channel inbound routing failed: {error}");
            }
        }
    });

    vec![delivery_task, inbound_task]
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::channels::{ChannelCapabilities, SentIds};
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::{RecordingProcessSpawner, TestServicesBuilder};
    use cairn_core_base::storage::{migrated_test_db, RowExt, SearchIndex};
    use std::sync::Mutex;

    #[derive(Default)]
    struct Recorder {
        sends: Mutex<Vec<OutboundMessage>>,
        first_error: Option<ChannelSendError>,
    }

    #[async_trait::async_trait]
    impl ChannelProvider for Recorder {
        fn capabilities(&self) -> ChannelCapabilities {
            ChannelCapabilities {
                native_reply: true,
                max_text_len: None,
            }
        }

        async fn send(&self, message: &OutboundMessage) -> Result<SentIds, ChannelSendError> {
            let mut sends = self.sends.lock().unwrap();
            sends.push(message.clone());
            if let Some(error) = self.first_error.as_ref().filter(|_| sends.len() == 1) {
                Err(error.clone())
            } else {
                Ok(SentIds {
                    primary_guid: format!("sent-{}", sends.len()),
                })
            }
        }

        fn subscribe(&self) -> tokio::sync::mpsc::Receiver<InboundEvent> {
            tokio::sync::mpsc::channel(1).1
        }

        fn health(&self) -> ChannelHealth {
            ChannelHealth::Ready
        }
    }

    async fn fixture(name: &str) -> Orchestrator {
        let temp = tempfile::tempdir().unwrap().keep();
        let db = Arc::new(migrated_test_db(name).await);
        let search = Arc::new(SearchIndex::open_or_create(temp.join("search")).unwrap());
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(db.clone(), search)),
            Arc::new(
                TestServicesBuilder::new()
                    .with_process(RecordingProcessSpawner::new().clone())
                    .build(),
            ),
            temp.join("config"),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        assert!(orch.fleet.runner_events().flush(Duration::from_secs(30)));
        db.execute_script(
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w', 'Workspace', 1, 1);
             INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'w', 'Cairn', 'cairn', '/tmp/cairn', 1, 1);
             INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
               VALUES ('t-closed', 'p', 'closed', 'closed', 1, 1),
                      ('t-first', 'p', 'first', 'active', 2, 2),
                      ('t-last', 'p', 'last', 'active', 3, 3);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('i-live', 'p', 42, 'Addressed issue', 'active', 1, 1);
             INSERT INTO jobs (id, issue_id, project_id, status, node_name, uri_segment, created_at, updated_at)
               VALUES ('j-root', 'i-live', 'p', 'complete', 'planner', 'planner', 9, 9),
                      ('j-sender', 'i-live', 'p', 'complete', 'builder', 'builder', 10, 10);
             INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
               VALUES ('r-root', 'p', 'j-root', 'complete', 20, 20),
                      ('r-sender', 'p', 'j-sender', 'complete', 10, 10);",
        ).await.unwrap();
        orch
    }

    fn destination(provider: &str) -> &'static str {
        if provider == "telegram" {
            "telegram:42"
        } else {
            "imessage:+15551234567"
        }
    }

    fn incoming(provider: &str, guid: Option<&str>, text: &str) -> InboundEvent {
        let conversation = destination(provider).into();
        let sender = "operator".into();
        if let Some(guid) = guid {
            InboundEvent::Reply {
                bound_guid: guid.into(),
                conversation,
                sender,
                text: text.into(),
                message_guid: None,
            }
        } else {
            InboundEvent::Bare {
                conversation,
                sender,
                text: text.into(),
                message_guid: None,
            }
        }
    }

    async fn thread_messages(db: &LocalDb, thread: &str) -> Vec<String> {
        db.query_all(
            "SELECT content FROM messages WHERE channel_type = 'thread' AND channel_id = ?1
              ORDER BY rowid",
            (thread.to_string(),),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_restarted_router_never_retries_uncertain_delivery() {
        let orch = fixture("direct-channel-uncertain.db").await;
        let provider = Arc::new(Recorder {
            first_error: Some(ChannelSendError::OutcomeUnknown(
                "imsg did not confirm delivery".into(),
            )),
            ..Recorder::default()
        });
        let router = ChannelRouter {
            orch,
            provider: provider.clone(),
            provider_id: "imessage",
        };
        let id = agent_message::enqueue(
            router.ledger(),
            &destination(router.provider_id).parse().unwrap(),
            "cairn://p/cairn/42/1/builder",
            Some("j-sender"),
            "Intentional text",
            None,
        )
        .await
        .unwrap();
        router.deliver_pending().await.unwrap();
        let row = ledger::get_by_id(router.ledger(), &id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.status, "failed");
        assert_eq!(row.attempts, 1);
        assert!(row.next_attempt_at.is_none());
        let restarted = ChannelRouter {
            orch: router.orch.clone(),
            provider: provider.clone(),
            provider_id: "imessage",
        };
        restarted.deliver_pending().await.unwrap();
        assert_eq!(provider.sends.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_restarted_router_retries_intentional_delivery_and_ignores_legacy_gates() {
        let orch = fixture("direct-channel-retry.db").await;
        let provider = Arc::new(Recorder {
            first_error: Some("temporarily unavailable".into()),
            ..Recorder::default()
        });
        let router = ChannelRouter {
            orch,
            provider: provider.clone(),
            provider_id: "imessage",
        };
        let id = agent_message::enqueue(
            router.ledger(),
            &destination(router.provider_id).parse().unwrap(),
            "cairn://p/cairn/42/1/builder",
            Some("j-sender"),
            "Intentional text",
            Some(ledger::OutboundReply {
                to: "inbound",
                guid: Some("original"),
            }),
        )
        .await
        .unwrap();
        router.ledger().execute_script(
            "INSERT INTO channel_outbound
               (id, channel, kind, binding_ref, conversation, rendered_text, rendering, status, created_at)
               VALUES ('q','imessage','question','q','i','question','text','pending',1),
                      ('p','imessage','permission','p','i','permission','text','pending',1),
                      ('r','imessage','review','r','i','review','text','pending',1),
                      ('route','imessage','route','route','i','route','text','pending',1);",
        ).await.unwrap();
        router.deliver_pending().await.unwrap();
        let failed = ledger::get_by_id(router.ledger(), &id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(failed.status, "failed");
        assert_eq!(failed.attempts, 1);
        assert!(failed.next_attempt_at > failed.last_attempt_at);
        router.deliver_pending().await.unwrap();
        assert_eq!(provider.sends.lock().unwrap().len(), 1);
        router
            .ledger()
            .execute(
                "UPDATE channel_outbound SET next_attempt_at = 1 WHERE id = ?1",
                (id.as_str(),),
            )
            .await
            .unwrap();
        let restarted = ChannelRouter {
            orch: router.orch.clone(),
            provider: provider.clone(),
            provider_id: "imessage",
        };
        restarted.deliver_pending().await.unwrap();
        restarted.deliver_pending().await.unwrap();
        let row = ledger::get_by_id(restarted.ledger(), &id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.kind, "message");
        assert_eq!(row.status, "sent");
        assert_eq!(row.provider_guid.as_deref(), Some("sent-2"));
        assert_eq!(restarted.ledger().query_one(
            "SELECT COUNT(*) FROM channel_outbound WHERE status = 'pending' AND kind IN ('question','permission','review','route')", (), |row| row.i64(0),
        ).await.unwrap(), 4);
        let sends = provider.sends.lock().unwrap();
        assert_eq!(sends.len(), 2);
        assert!(sends
            .iter()
            .all(|send| send.text == "Intentional text"
                && send.reply_to.as_deref() == Some("original")));
    }

    #[tokio::test]
    async fn operator_text_prefers_typed_thread_then_native_reply_then_last_sender() {
        for provider_id in ["imessage", "telegram"] {
            let orch = fixture(&format!("direct-channel-routing-{provider_id}.db")).await;
            let provider = Arc::new(Recorder::default());
            let router = ChannelRouter {
                orch,
                provider: provider.clone(),
                provider_id,
            };
            let db = router.ledger();
            let node_send = agent_message::enqueue(
                db,
                &destination(provider_id).parse().unwrap(),
                "cairn://p/cairn/42/1/builder",
                Some("j-sender"),
                "From the node",
                None,
            )
            .await
            .unwrap();
            ledger::mark_sent(db, &node_send, "node-guid", 1)
                .await
                .unwrap();
            let thread_send = agent_message::enqueue(
                db,
                &destination(provider_id).parse().unwrap(),
                "cairn://p/cairn/t/last",
                None,
                "From the thread",
                None,
            )
            .await
            .unwrap();
            ledger::mark_sent(db, &thread_send, "thread-guid", 2)
                .await
                .unwrap();
            let other = if provider_id == "telegram" {
                "imessage"
            } else {
                "telegram"
            };
            db.execute(
                "INSERT INTO channel_outbound
                 (id, channel, kind, binding_ref, conversation, provider_guid, rendered_text, rendering, status, created_at, sent_at)
                 VALUES ('other', ?1, 'message', 'message:other:cairn://p/cairn/t/first', 'other', 'node-guid', 'x', 'text', 'sent', 3, 3),
                        ('legacy', ?2, 'permission', 'legacy', 'operator', 'perm', 'allow?', 'text', 'sent', 4, 4)",
                (other.to_string(), provider_id.to_string()),
            ).await.unwrap();
            router
                .handle_inbound(incoming(provider_id, Some("node-guid"), "/help"))
                .await
                .unwrap();
            router
                .handle_inbound(incoming(provider_id, None, "@alice hello"))
                .await
                .unwrap();
            router
                .handle_inbound(incoming(provider_id, Some("perm"), "Legacy reply is text"))
                .await
                .unwrap();
            let queued = db
                .query_all("SELECT job_id, content FROM queued_messages", (), |row| {
                    Ok((row.text(0)?, row.text(1)?))
                })
                .await
                .unwrap();
            assert_eq!(queued.len(), 1);
            assert_eq!(queued[0].0, "j-sender");
            let transport = if provider_id == "telegram" {
                "Telegram"
            } else {
                "iMessage"
            };
            assert_eq!(
                queued[0].1,
                format!(
                    "[Direct message from operator via {provider_id}] /help\n\
                     (Reply on {transport} with write {{target:\"cairn://operator/{provider_id}\", \
                     mode:\"append\", payload:{{content}}}}; an ordinary chat reply stays in Cairn.)"
                )
            );
            assert_eq!(
                thread_messages(db, "t-last").await,
                ["@alice hello", "Legacy reply is text"]
            );
            assert!(thread_messages(db, "t-first").await.is_empty());

            db.execute(
                "INSERT INTO operator_messages (id, project_id, sender_home, sender_job_id, via, content, created_at)
                 VALUES ('old', 'p', 'cairn://p/cairn/t/first', 'j-sender', ?1, 'Historical text', 1)",
                (provider_id,),
            ).await.unwrap();
            db.execute(
                "INSERT INTO channel_outbound
                    (id, channel, kind, binding_ref, conversation, job_id, rendered_text, rendering, status, created_at)
                 VALUES ('old', ?1, 'operator', 'operator:old', ?2, 'j-sender', 'Historical rendered text', 'text', 'pending', 1)",
                (provider_id, destination(provider_id)),
            ).await.unwrap();
            router.deliver_pending().await.unwrap();
            let row = ledger::get_by_id(db, "old").await.unwrap().unwrap();
            assert_eq!(row.status, "sent");
            assert_eq!(row.provider_guid.as_deref(), Some("sent-1"));
            router
                .handle_inbound(incoming(
                    provider_id,
                    Some("sent-1"),
                    "Native historical reply",
                ))
                .await
                .unwrap();
            router
                .handle_inbound(incoming(provider_id, None, "Unaddressed historical reply"))
                .await
                .unwrap();
            assert_eq!(
                thread_messages(db, "t-first").await,
                ["Native historical reply", "Unaddressed historical reply"]
            );
            assert_eq!(db.query_one(
                "SELECT seen_at IS NULL AND answered_at IS NULL FROM operator_messages WHERE id = 'old'",
                (), |row| row.i64(0),
            ).await.unwrap(), 1);

            db.execute_script(
                "INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
                   VALUES ('t-channels', 'p', 'channels', 'active', 4, 4),
                          ('t-parent', 'p', 'parent', 'active', 5, 5);
                 INSERT INTO threads
                   (id, project_id, name, status, created_at, updated_at, parent_thread_id)
                   VALUES ('t-child', 'p', 'child', 'active', 6, 6, 't-parent');",
            )
            .await
            .unwrap();
            let admitted = [
                (
                    None,
                    "@cairn/channels hello",
                    "hello",
                    "channels",
                    "@cairn/channels",
                ),
                (
                    Some("node-guid"),
                    "  @CAIRN/channels: colon",
                    "colon",
                    "channels",
                    "@CAIRN/channels",
                ),
                (
                    None,
                    "@cairn/channels, comma",
                    "comma",
                    "channels",
                    "@cairn/channels",
                ),
                (
                    None,
                    "@cairn/parent/child hello",
                    "hello",
                    "parent/child",
                    "@cairn/parent/child",
                ),
                (
                    None,
                    "@cairn/t/channels marked",
                    "marked",
                    "channels",
                    "@cairn/t/channels",
                ),
            ];
            for (guid, text, ..) in admitted {
                router
                    .handle_inbound(incoming(provider_id, guid, text))
                    .await
                    .unwrap();
            }
            let rejected = [
                (
                    None,
                    "@missing/channels typo",
                    "unknown_target",
                    "@missing/channels",
                ),
                (
                    Some("node-guid"),
                    "@cairn/chanels typo",
                    "unknown_target",
                    "@cairn/chanels",
                ),
                (
                    None,
                    "@cairn/closed hello",
                    "unknown_target",
                    "@cairn/closed",
                ),
                (
                    None,
                    "@cairn/channels:  ",
                    "empty_addressed_message",
                    "@cairn/channels",
                ),
            ];
            for (guid, text, ..) in rejected {
                router
                    .handle_inbound(incoming(provider_id, guid, text))
                    .await
                    .unwrap();
            }

            assert_eq!(
                thread_messages(db, "t-channels").await,
                ["hello", "colon", "comma", "marked"]
            );
            assert_eq!(thread_messages(db, "t-child").await, ["hello"]);
            assert!(thread_messages(db, "t-parent").await.is_empty());
            assert!(thread_messages(db, "t-closed").await.is_empty());
            assert_eq!(
                thread_messages(db, "t-first").await,
                ["Native historical reply", "Unaddressed historical reply"]
            );
            assert_eq!(
                thread_messages(db, "t-last").await,
                ["@alice hello", "Legacy reply is text"]
            );
            assert_eq!(
                db.query_one("SELECT COUNT(*) FROM queued_messages", (), |row| row.i64(0))
                    .await
                    .unwrap(),
                1
            );
            let typed = db
                .query_all(
                    "SELECT text, target_uri, addressed_by FROM channel_inbound
                     WHERE addressed_by LIKE '@%' AND rejection_reason IS NULL ORDER BY rowid",
                    (),
                    |row| {
                        Ok((
                            row.text(0)?,
                            row.text(1)?,
                            ledger::InboundAddress::parse(&row.text(2)?),
                        ))
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                typed,
                admitted.map(|(_, _, body, home, mention)| (
                    body.to_string(),
                    format!("cairn://p/cairn/t/{home}"),
                    ledger::InboundAddress::Typed(mention.into()),
                ))
            );
            let rejections = db
                .query_all(
                    "SELECT text, rejection_reason, target_uri FROM channel_inbound
                     WHERE rejection_reason IS NOT NULL ORDER BY rowid",
                    (),
                    |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
                )
                .await
                .unwrap();
            assert_eq!(
                rejections,
                rejected.map(|(_, text, reason, _)| (text.to_string(), reason.to_string(), None))
            );
            let sends = provider.sends.lock().unwrap();
            assert_eq!(sends.len(), 1 + rejected.len());
            for (send, (_, _, reason, mention)) in sends[1..].iter().zip(rejected) {
                assert_eq!(send.conversation, destination(provider_id));
                assert_eq!(
                    send.text,
                    if reason == "empty_addressed_message" {
                        format!("Include a message after {mention}.")
                    } else {
                        format!("No open thread found for {mention}. Your text is saved in Cairn.")
                    }
                );
            }
        }
    }

    #[tokio::test]
    async fn a_leading_project_mention_reaches_only_that_projects_root_thread() {
        for provider_id in ["imessage", "telegram"] {
            let orch = fixture(&format!("direct-channel-project-root-{provider_id}.db")).await;
            let provider = Arc::new(Recorder::default());
            let router = ChannelRouter {
                orch,
                provider: provider.clone(),
                provider_id,
            };
            let db = router.ledger();
            db.execute_script(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
                   VALUES ('p-rootless', 'w', 'Rootless', 'rootless', '/tmp/rootless', 1, 1),
                          ('p-renamed', 'w', 'Renamed', 'renamed', '/tmp/renamed', 1, 1);
                 INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
                   VALUES ('t-root', 'p', 'root', 'active', 4, 4),
                          ('t-general', 'p-rootless', 'general', 'active', 5, 5),
                          ('t-former', 'p-renamed', 'former', 'active', 6, 6);
                 INSERT INTO thread_address_aliases (project_id, name, thread_id, kind, created_at)
                   VALUES ('p-renamed', 'root', 't-former', 'renamed', 7);",
            )
            .await
            .unwrap();
            let last_send = agent_message::enqueue(
                db,
                &destination(provider_id).parse().unwrap(),
                "cairn://p/cairn/t/last",
                None,
                "From the thread",
                None,
            )
            .await
            .unwrap();
            ledger::mark_sent(db, &last_send, "last-guid", 1)
                .await
                .unwrap();

            let admitted = [
                (None, "@cairn hello", "hello", "@cairn"),
                (Some("last-guid"), "  @cairn: colon", "colon", "@cairn"),
                (None, "@cairn, comma", "comma", "@cairn"),
                (
                    Some("last-guid"),
                    "@CAIRN\nmixed case",
                    "mixed case",
                    "@CAIRN",
                ),
            ];
            for (guid, text, ..) in admitted {
                router
                    .handle_inbound(incoming(provider_id, guid, text))
                    .await
                    .unwrap();
            }
            let rejected = [
                (
                    None,
                    "@cairn",
                    "empty_addressed_message",
                    "Include a message after @cairn.",
                ),
                (
                    Some("last-guid"),
                    "@cairn:  ",
                    "empty_addressed_message",
                    "Include a message after @cairn.",
                ),
                (
                    Some("last-guid"),
                    "@rootless hello",
                    "unknown_target",
                    "No open root thread found for @rootless. Your text is saved in Cairn.",
                ),
                (
                    None,
                    "@renamed hello",
                    "unknown_target",
                    "No open root thread found for @renamed. Your text is saved in Cairn.",
                ),
            ];
            for (guid, text, ..) in rejected {
                router
                    .handle_inbound(incoming(provider_id, guid, text))
                    .await
                    .unwrap();
            }

            assert_eq!(
                thread_messages(db, "t-root").await,
                admitted.map(|(_, _, body, _)| body)
            );
            for untouched in ["t-first", "t-last", "t-general", "t-former"] {
                assert!(
                    thread_messages(db, untouched).await.is_empty(),
                    "{untouched}"
                );
            }
            assert_eq!(
                db.query_one(
                    "SELECT COUNT(*) FROM threads WHERE name = 'root'",
                    (),
                    |row| row.i64(0)
                )
                .await
                .unwrap(),
                1
            );
            let inbound = db
                .query_all(
                    "SELECT text, target_uri, addressed_by, rejection_reason
                     FROM channel_inbound ORDER BY rowid",
                    (),
                    |row| {
                        Ok((
                            row.text(0)?,
                            row.opt_text(1)?,
                            row.opt_text(2)?
                                .map(|token| ledger::InboundAddress::parse(&token)),
                            row.opt_text(3)?,
                        ))
                    },
                )
                .await
                .unwrap();
            let expected: Vec<_> = admitted
                .into_iter()
                .map(|(_, _, body, mention)| {
                    (
                        body.to_string(),
                        Some("cairn://p/cairn/t/root".to_string()),
                        Some(ledger::InboundAddress::Typed(mention.into())),
                        None,
                    )
                })
                .chain(rejected.into_iter().map(|(_, text, reason, _)| {
                    (text.to_string(), None, None, Some(reason.to_string()))
                }))
                .collect();
            assert_eq!(inbound, expected);
            let notices: Vec<_> = provider
                .sends
                .lock()
                .unwrap()
                .iter()
                .map(|send| send.text.clone())
                .collect();
            assert_eq!(notices, rejected.map(|(_, _, _, notice)| notice));
        }
    }

    #[tokio::test]
    async fn an_unreachable_sender_does_not_lose_text_or_fall_back() {
        let orch = fixture("direct-channel-closed-sender.db").await;
        std::fs::create_dir_all(&orch.config_dir).unwrap();
        std::fs::write(
            cairn_core::config::settings::get_settings_path(&orch.config_dir),
            "channels:\n  defaultProject: cairn\n",
        )
        .unwrap();
        let provider = Arc::new(Recorder::default());
        let router = ChannelRouter {
            orch,
            provider: provider.clone(),
            provider_id: "telegram",
        };
        let db = router.ledger();
        let id = agent_message::enqueue(
            db,
            &destination(router.provider_id).parse().unwrap(),
            "cairn://p/cairn/t/closed",
            None,
            "From the closed thread",
            None,
        )
        .await
        .unwrap();
        ledger::mark_sent(db, &id, "closed-guid", 1).await.unwrap();
        router
            .handle_inbound(incoming("telegram", Some("closed-guid"), "Native reply"))
            .await
            .unwrap();
        router
            .handle_inbound(incoming("telegram", None, "Bare text"))
            .await
            .unwrap();
        assert!(thread_messages(db, "t-first").await.is_empty());
        assert!(thread_messages(db, "t-closed").await.is_empty());
        let rejections = db
            .query_all(
                "SELECT text, rejection_reason FROM channel_inbound ORDER BY rowid",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            rejections,
            [
                ("Native reply".into(), "sender_unreachable".into()),
                ("Bare text".into(), "sender_unreachable".into()),
            ]
        );
        let sends = provider.sends.lock().unwrap();
        assert_eq!(sends.len(), 2);
        assert!(sends
            .iter()
            .all(|send| send.text.contains("cairn://p/cairn/t/closed")));
    }

    #[tokio::test]
    async fn empty_history_notices_unset_default_then_uses_the_oldest_open_thread() {
        let orch = fixture("direct-channel-empty-history.db").await;
        let provider = Arc::new(Recorder::default());
        let router = ChannelRouter {
            orch,
            provider: provider.clone(),
            provider_id: "telegram",
        };
        router
            .handle_inbound(incoming("telegram", None, "Before configuration"))
            .await
            .unwrap();
        assert!(thread_messages(router.ledger(), "t-first").await.is_empty());
        assert_eq!(
            provider.sends.lock().unwrap()[0].text,
            "No agent has messaged you on this transport yet."
        );
        std::fs::create_dir_all(&router.orch.config_dir).unwrap();
        std::fs::write(
            cairn_core::config::settings::get_settings_path(&router.orch.config_dir),
            "channels:\n  defaultProject: cairn\n",
        )
        .unwrap();
        router
            .handle_inbound(incoming("telegram", None, "After configuration"))
            .await
            .unwrap();
        assert_eq!(
            thread_messages(router.ledger(), "t-first").await,
            ["After configuration"]
        );
        assert!(thread_messages(router.ledger(), "t-last").await.is_empty());
        assert_eq!(provider.sends.lock().unwrap().len(), 1);
    }
}
