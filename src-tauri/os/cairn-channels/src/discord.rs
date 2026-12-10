//! Discord provider using a local Serenity gateway client.

use super::{
    ChannelCapabilities, ChannelHealth, ChannelProvider, InboundEvent, OutboundAsk,
    OutboundMessage, PostedCard, ResolvedQuestionMessage, SentIds, StateCardMessage,
};
use async_trait::async_trait;
use serenity::{
    all::{
        ButtonStyle, Channel, ChannelId, ChannelType, Context, CreateActionRow, CreateButton,
        CreateChannel, CreateInteractionResponse, CreateMessage, CreateThread, EditMessage,
        EditThread, EventHandler, GatewayIntents, GetMessages, GuildId, Interaction, Message,
        MessageId, MessageReference, Permissions, Ready, ShardManager, UserId,
    },
    client::ClientBuilder,
    http::{Http, HttpBuilder},
};
use std::{
    collections::HashSet,
    sync::{
        atomic::{AtomicBool, AtomicI64, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::mpsc;

/// Serenity's HTTP client on the process's shared TLS config. Its default
/// builds a fresh reqwest client, and with it reloads the platform root store,
/// inside whichever task constructs it. (The gateway socket is serenity's own
/// tungstenite dial with compiled-in roots, which asks the OS nothing.)
fn discord_http(token: &str) -> Http {
    HttpBuilder::new(token)
        .client(cairn_tls::client().clone())
        .build()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscordRemoteChannel {
    pub channel_id: u64,
    pub parent_id: Option<u64>,
    pub topic: Option<String>,
    pub archived: bool,
    pub locked: bool,
}

fn permission_degradation(permissions: DiscordGuildPermissions) -> Option<String> {
    let mut missing = Vec::new();
    if !permissions.manage_channels {
        missing.push("MANAGE_CHANNELS");
    }
    if !permissions.manage_messages {
        missing.push("MANAGE_MESSAGES");
    }
    if !permissions.manage_threads {
        missing.push("MANAGE_THREADS");
    }
    if !permissions.send_messages_in_threads {
        missing.push("SEND_MESSAGES_IN_THREADS");
    }
    (!missing.is_empty()).then(|| {
        format!(
            "Discord bot is missing required guild permissions: {}. Update the bot role in the configured guild.",
            missing.join(", ")
        )
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiscordGuildPermissions {
    pub manage_channels: bool,
    pub manage_threads: bool,
    pub manage_messages: bool,
    pub send_messages_in_threads: bool,
}

#[async_trait]
impl DiscordApi for DiscordProvider {
    async fn inspect_guild_permissions(
        &self,
        guild_id: u64,
    ) -> Result<DiscordGuildPermissions, String> {
        let guild_id = GuildId::new(guild_id);
        let guild = guild_id
            .to_partial_guild(&self.http)
            .await
            .map_err(|error| format!("could not inspect Discord guild {guild_id}: {error}"))?;
        let user = self
            .http
            .get_current_user()
            .await
            .map_err(|error| format!("could not identify the Discord bot: {error}"))?;
        let member = guild_id
            .member(&self.http, user.id)
            .await
            .map_err(|error| format!("could not inspect the Discord bot guild member: {error}"))?;
        let permissions = guild.member_permissions(&member);
        Ok(DiscordGuildPermissions {
            manage_channels: permissions.contains(Permissions::MANAGE_CHANNELS),
            manage_threads: permissions.contains(Permissions::MANAGE_THREADS),
            manage_messages: permissions.contains(Permissions::MANAGE_MESSAGES),
            send_messages_in_threads: permissions.contains(Permissions::SEND_MESSAGES_IN_THREADS),
        })
    }

    async fn inspect_channel(&self, channel_id: u64) -> Result<DiscordRemoteChannel, String> {
        let channel = ChannelId::new(channel_id)
            .to_channel(&self.http)
            .await
            .map_err(|error| format!("could not inspect Discord channel {channel_id}: {error}"))?;
        let Channel::Guild(channel) = channel else {
            return Err(format!(
                "Discord channel {channel_id} is not a guild channel"
            ));
        };
        Ok(DiscordRemoteChannel {
            channel_id,
            parent_id: channel.parent_id.map(|id| id.get()),
            topic: channel.topic,
            archived: channel
                .thread_metadata
                .as_ref()
                .is_some_and(|meta| meta.archived),
            locked: channel
                .thread_metadata
                .as_ref()
                .is_some_and(|meta| meta.locked),
        })
    }

    async fn find_channel_by_marker(
        &self,
        guild_id: u64,
        marker: &str,
    ) -> Result<Option<DiscordRemoteChannel>, String> {
        let channels = GuildId::new(guild_id)
            .channels(&self.http)
            .await
            .map_err(|error| format!("could not list Discord guild channels: {error}"))?;
        Ok(channels
            .values()
            .find(|channel| channel.topic.as_deref() == Some(marker))
            .map(|channel| DiscordRemoteChannel {
                channel_id: channel.id.get(),
                parent_id: channel.parent_id.map(|id| id.get()),
                topic: channel.topic.clone(),
                archived: channel
                    .thread_metadata
                    .as_ref()
                    .is_some_and(|meta| meta.archived),
                locked: channel
                    .thread_metadata
                    .as_ref()
                    .is_some_and(|meta| meta.locked),
            }))
    }

    async fn create_category(
        &self,
        guild_id: u64,
        name: &str,
        _marker: &str,
    ) -> Result<u64, String> {
        GuildId::new(guild_id)
            .create_channel(
                &self.http,
                CreateChannel::new(name).kind(ChannelType::Category),
            )
            .await
            .map(|channel| channel.id.get())
            .map_err(|error| format!("could not create Discord category: {error}"))
    }

    async fn create_text_channel(
        &self,
        guild_id: u64,
        parent_id: u64,
        name: &str,
        marker: &str,
    ) -> Result<u64, String> {
        GuildId::new(guild_id)
            .create_channel(
                &self.http,
                CreateChannel::new(name)
                    .category(ChannelId::new(parent_id))
                    .topic(marker),
            )
            .await
            .map(|channel| channel.id.get())
            .map_err(|error| format!("could not create Discord text channel: {error}"))
    }

    async fn send_message(&self, channel_id: u64, body: &str) -> Result<u64, String> {
        ChannelId::new(channel_id)
            .send_message(&self.http, CreateMessage::new().content(body))
            .await
            .map(|message| message.id.get())
            .map_err(|error| format!("could not send Discord message: {error}"))
    }

    async fn create_public_thread(
        &self,
        channel_id: u64,
        seed_message_id: u64,
        name: &str,
    ) -> Result<u64, String> {
        ChannelId::new(channel_id)
            .create_thread_from_message(
                &self.http,
                MessageId::new(seed_message_id),
                CreateThread::new(name),
            )
            .await
            .map(|thread| thread.id.get())
            .map_err(|error| format!("could not create Discord thread: {error}"))
    }

    async fn edit_message(
        &self,
        channel_id: u64,
        message_id: u64,
        body: &str,
    ) -> Result<(), String> {
        ChannelId::new(channel_id)
            .edit_message(
                &self.http,
                MessageId::new(message_id),
                EditMessage::new().content(body),
            )
            .await
            .map(|_| ())
            .map_err(|error| format!("could not edit Discord message: {error}"))
    }

    async fn pin_message(&self, channel_id: u64, message_id: u64) -> Result<(), String> {
        ChannelId::new(channel_id)
            .pin(&self.http, MessageId::new(message_id))
            .await
            .map_err(|error| format!("could not pin Discord message: {error}"))
    }

    async fn find_message_by_marker(
        &self,
        channel_id: u64,
        marker: &str,
    ) -> Result<Option<u64>, String> {
        ChannelId::new(channel_id)
            .messages(&self.http, GetMessages::new().limit(100))
            .await
            .map(|messages| {
                messages
                    .into_iter()
                    .find(|message| message.author.bot && message.content.contains(marker))
                    .map(|message| message.id.get())
            })
            .map_err(|error| format!("could not search Discord messages: {error}"))
    }

    async fn set_thread_archived(&self, channel_id: u64, archived: bool) -> Result<(), String> {
        ChannelId::new(channel_id)
            .edit_thread(&self.http, EditThread::new().archived(archived))
            .await
            .map(|_| ())
            .map_err(|error| format!("could not update Discord thread archive state: {error}"))
    }

    async fn lock_thread(&self, channel_id: u64) -> Result<(), String> {
        ChannelId::new(channel_id)
            .edit_thread(&self.http, EditThread::new().locked(true).archived(true))
            .await
            .map(|_| ())
            .map_err(|error| format!("could not lock Discord thread: {error}"))
    }
}

/// The complete side-effect boundary used by Discord surface reconciliation.
///
/// Keeping IDs and lifecycle inputs provider-neutral makes every transition
/// testable without a gateway connection and keeps Serenity out of durable state.
#[async_trait]
pub trait DiscordApi: Send + Sync {
    async fn inspect_guild_permissions(
        &self,
        guild_id: u64,
    ) -> Result<DiscordGuildPermissions, String>;
    async fn inspect_channel(&self, channel_id: u64) -> Result<DiscordRemoteChannel, String>;
    async fn find_channel_by_marker(
        &self,
        guild_id: u64,
        marker: &str,
    ) -> Result<Option<DiscordRemoteChannel>, String>;
    async fn create_category(&self, guild_id: u64, name: &str, marker: &str)
        -> Result<u64, String>;
    async fn create_text_channel(
        &self,
        guild_id: u64,
        parent_id: u64,
        name: &str,
        marker: &str,
    ) -> Result<u64, String>;
    async fn send_message(&self, channel_id: u64, body: &str) -> Result<u64, String>;
    async fn create_public_thread(
        &self,
        channel_id: u64,
        seed_message_id: u64,
        name: &str,
    ) -> Result<u64, String>;
    async fn edit_message(
        &self,
        channel_id: u64,
        message_id: u64,
        body: &str,
    ) -> Result<(), String>;
    async fn pin_message(&self, _channel_id: u64, _message_id: u64) -> Result<(), String> {
        Err("pinning Discord messages is not implemented".into())
    }
    async fn find_message_by_marker(
        &self,
        _channel_id: u64,
        _marker: &str,
    ) -> Result<Option<u64>, String> {
        Ok(None)
    }
    async fn set_thread_archived(&self, channel_id: u64, archived: bool) -> Result<(), String>;
    async fn lock_thread(&self, channel_id: u64) -> Result<(), String>;
}

/// Wake an archived thread before sending, while respecting a locked thread.
pub async fn ensure_channel_sendable(api: &dyn DiscordApi, channel_id: u64) -> Result<(), String> {
    let remote = api.inspect_channel(channel_id).await?;
    if remote.locked {
        return Err(format!("Discord thread {channel_id} is locked"));
    }
    if remote.archived {
        api.set_thread_archived(channel_id, false).await?;
    }
    Ok(())
}

/// Graceful gateway shutdown, kept separate from the task so the caller can
/// select on task completion and request shutdown before awaiting it.
pub struct DiscordGatewayShutdown {
    shard_manager: Arc<ShardManager>,
}

impl DiscordGatewayShutdown {
    pub async fn shutdown(&self) {
        self.shard_manager.shutdown_all().await;
    }
}

pub struct DiscordProvider {
    token: String,
    http: Arc<Http>,
    guild_id: GuildId,
    allowed_users: HashSet<UserId>,
    tx: mpsc::Sender<InboundEvent>,
    rx: Mutex<Option<mpsc::Receiver<InboundEvent>>>,
    active: AtomicBool,
    started_at: AtomicI64,
    last_update_at: AtomicI64,
    last_error: Mutex<Option<String>>,
    permission_degradation: Mutex<Option<String>>,
}

impl DiscordProvider {
    pub fn new(
        token: impl Into<String>,
        guild_id: u64,
        allowed_user_ids: impl IntoIterator<Item = u64>,
    ) -> Arc<Self> {
        let token = token.into();
        let (tx, rx) = mpsc::channel(128);
        Arc::new(Self {
            http: Arc::new(discord_http(&token)),
            token,
            guild_id: GuildId::new(guild_id),
            allowed_users: allowed_user_ids.into_iter().map(UserId::new).collect(),
            tx,
            rx: Mutex::new(Some(rx)),
            active: AtomicBool::new(false),
            started_at: AtomicI64::new(0),
            last_update_at: AtomicI64::new(0),
            last_error: Mutex::new(None),
            permission_degradation: Mutex::new(None),
        })
    }

    pub async fn start(
        self: &Arc<Self>,
    ) -> Result<
        (
            tokio::task::JoinHandle<Result<(), String>>,
            DiscordGatewayShutdown,
        ),
        String,
    > {
        let permissions = self
            .inspect_guild_permissions(self.guild_id.get())
            .await
            .map_err(|error| self.record_failure(error))?;
        *self
            .permission_degradation
            .lock()
            .expect("Discord permission health lock poisoned") =
            permission_degradation(permissions);
        let intents = GatewayIntents::GUILDS
            | GatewayIntents::GUILD_MESSAGES
            | GatewayIntents::DIRECT_MESSAGES
            | GatewayIntents::MESSAGE_CONTENT;
        let mut client = ClientBuilder::new_with_http(discord_http(&self.token), intents)
            .event_handler_arc(self.clone())
            .await
            .map_err(|error| {
                self.record_failure(format!("Discord authentication failed: {error}"))
            })?;
        let shard_manager = client.shard_manager.clone();
        let provider = self.clone();
        let task = cairn_common::task::spawn(async move {
            let result = client.start_autosharded().await;
            provider.active.store(false, Ordering::Release);
            match result {
                Ok(()) => Err(provider.record_failure("Discord gateway stopped".into())),
                Err(error) => {
                    let detail = gateway_error(&error.to_string());
                    Err(provider.record_failure(detail))
                }
            }
        });
        Ok((task, DiscordGatewayShutdown { shard_manager }))
    }

    fn record_failure(&self, reason: String) -> String {
        *self
            .last_error
            .lock()
            .expect("Discord health lock poisoned") = Some(reason.clone());
        reason
    }

    fn conversation_channel(&self, conversation: &str) -> Result<ChannelId, String> {
        discord_channel_in_guild(conversation, self.guild_id.get()).map(ChannelId::new)
    }
}

/// The channel a conversation names, accepted only in its canonical
/// `discord:<guild>/<channel>` form and only inside the configured guild. Every
/// Discord send and edit resolves its target through this; a bare channel id is
/// refused, so callers hand the provider the canonical address.
pub fn discord_channel_in_guild(conversation: &str, guild: u64) -> Result<u64, String> {
    let address = conversation
        .parse::<super::address::ConversationAddress>()
        .map_err(|error| error.to_string())?;
    match address.destination() {
        super::address::ConversationDestination::Discord {
            guild_id,
            channel_id,
        } if *guild_id == guild => Ok(*channel_id),
        super::address::ConversationDestination::Discord { guild_id, .. } => Err(format!(
            "Discord conversation belongs to guild {guild_id}, not configured guild {guild}"
        )),
        _ => Err("conversation is not a Discord address".into()),
    }
}

#[async_trait]
impl EventHandler for DiscordProvider {
    async fn ready(&self, _ctx: Context, _ready: Ready) {
        self.active.store(true, Ordering::Release);
        self.started_at.store(now(), Ordering::Release);
        *self
            .last_error
            .lock()
            .expect("Discord health lock poisoned") = None;
    }

    async fn message(&self, _ctx: Context, message: Message) {
        self.last_update_at.store(now(), Ordering::Release);
        if let Some(event) = map_message(&message, self.guild_id, &self.allowed_users) {
            if self.tx.send(event).await.is_err() {
                self.active.store(false, Ordering::Release);
                self.record_failure("Discord inbound subscriber was dropped".into());
            }
        }
    }

    async fn interaction_create(&self, ctx: Context, interaction: Interaction) {
        let Interaction::Component(component) = interaction else {
            return;
        };
        self.last_update_at.store(now(), Ordering::Release);
        let event = map_component(&component, self.guild_id, &self.allowed_users);
        if event.is_none() {
            return;
        }
        if let Err(error) = component
            .create_response(&ctx.http, CreateInteractionResponse::Acknowledge)
            .await
        {
            log::warn!("could not acknowledge Discord component interaction: {error}");
        }
        if self
            .tx
            .send(event.expect("mapped Discord interaction"))
            .await
            .is_err()
        {
            self.active.store(false, Ordering::Release);
            self.record_failure("Discord inbound subscriber was dropped".into());
        }
    }
}

#[async_trait]
impl ChannelProvider for DiscordProvider {
    fn capabilities(&self) -> ChannelCapabilities {
        ChannelCapabilities {
            state_cards: true,
            structured_asks: true,
            open_options: true,
            edit_in_place: true,
            max_text_len: Some(2000),
            native_reply: true,
        }
    }

    async fn send(&self, message: &OutboundMessage) -> Result<SentIds, String> {
        let rendered = render_ask(&message.context_header, &message.ask);
        let channel = self.conversation_channel(&message.conversation)?;
        let reply_to = message
            .reply_to
            .as_deref()
            .map(|guid| parse_message(guid, channel))
            .transpose()?;
        ensure_channel_sendable(self, channel.get()).await?;
        let sent = channel
            .send_message(&self.http, create_message(rendered, channel, reply_to))
            .await
            .map_err(|error| {
                self.record_failure(format!("could not send Discord message: {error}"))
            })?;
        Ok(SentIds {
            primary_guid: scoped_message_id(sent.channel_id, sent.id),
            caption_guid: None,
        })
    }

    fn subscribe(&self) -> mpsc::Receiver<InboundEvent> {
        self.rx
            .lock()
            .expect("Discord subscription lock poisoned")
            .take()
            .expect("Discord provider supports one inbound subscriber")
    }

    fn liveness(&self) -> super::ChannelLiveness {
        let started = self.started_at.load(Ordering::Acquire);
        let updated = self.last_update_at.load(Ordering::Acquire);
        super::ChannelLiveness {
            active: self.active.load(Ordering::Acquire),
            started_at: (started != 0).then_some(started),
            last_receipt_at: (updated != 0).then_some(updated),
            last_receipt_rowid: None,
        }
    }

    fn health(&self) -> ChannelHealth {
        if self.active.load(Ordering::Acquire) {
            match self
                .permission_degradation
                .lock()
                .expect("Discord permission health lock poisoned")
                .clone()
            {
                Some(reason) => ChannelHealth::Degraded { reason },
                None => ChannelHealth::Ready,
            }
        } else {
            ChannelHealth::Unavailable {
                reason: self
                    .last_error
                    .lock()
                    .expect("Discord health lock poisoned")
                    .clone()
                    .unwrap_or_else(|| "Discord gateway is not connected".into()),
            }
        }
    }

    async fn cleanup_question(&self, message: &ResolvedQuestionMessage) -> Result<(), String> {
        let channel_id = self.conversation_channel(&message.conversation)?;
        let message_id = parse_message(&message.provider_guid, channel_id)?;
        channel_id
            .edit_message(&self.http, message_id, resolved_question_edit(message))
            .await
            .map(|_| ())
            .map_err(|error| format!("could not clear Discord buttons: {error}"))
    }

    async fn post_state_card(&self, message: &StateCardMessage) -> Result<PostedCard, String> {
        let channel = self.conversation_channel(&message.conversation)?;
        ensure_channel_sendable(self, channel.get()).await?;
        let sent = channel
            .send_message(
                &self.http,
                CreateMessage::new().content(render_state_card(&message.state)),
            )
            .await
            .map_err(|error| format!("could not post Discord state card: {error}"))?;
        Ok(PostedCard {
            provider_guid: scoped_message_id(sent.channel_id, sent.id),
        })
    }

    async fn edit_state_card(
        &self,
        provider_guid: &str,
        message: &StateCardMessage,
    ) -> Result<(), String> {
        let channel = self.conversation_channel(&message.conversation)?;
        ensure_channel_sendable(self, channel.get()).await?;
        let message_id = parse_message(provider_guid, channel)?;
        channel
            .edit_message(
                &self.http,
                message_id,
                EditMessage::new().content(render_state_card(&message.state)),
            )
            .await
            .map(|_| ())
            .map_err(|error| format!("could not edit Discord state card: {error}"))
    }

    async fn find_state_card(
        &self,
        conversation: &str,
        marker: &str,
    ) -> Result<Option<PostedCard>, String> {
        let channel = self.conversation_channel(conversation)?;
        self.find_message_by_marker(channel.get(), marker)
            .await
            .map(|found| {
                found.map(|message_id| PostedCard {
                    provider_guid: scoped_message_id(channel, MessageId::new(message_id)),
                })
            })
    }

    async fn pin_state_card(&self, conversation: &str, provider_guid: &str) -> Result<(), String> {
        let channel = self.conversation_channel(conversation)?;
        let message_id = parse_message(provider_guid, channel)?;
        self.pin_message(channel.get(), message_id.get()).await
    }
}

fn render_state_card(state: &super::state_card::AgentCardState) -> String {
    use super::state_card::{AgentPhase, CheckVerdict};

    let phase = match state.phase {
        AgentPhase::Running => "Running",
        AgentPhase::WaitingForUser => "Waiting for you",
        AgentPhase::Succeeded => "Succeeded",
        AgentPhase::Failed => "Failed",
        AgentPhase::Stopped => "Stopped",
    };
    let mut lines = vec![format!("**{}** · {phase}", state.agent_name)];
    // An ended job keeps its authored in-progress todo; it is not happening now.
    let live = matches!(
        state.phase,
        AgentPhase::Running | AgentPhase::WaitingForUser
    );
    if let (true, Some(active)) = (live, state.active_todo.as_deref()) {
        lines.push(format!("**Now:** {active}"));
    }
    if state.todos.total > 0 {
        lines.push(format!(
            "**Todos:** {}/{} complete",
            state.todos.completed, state.todos.total
        ));
    }
    if let Some(pr) = &state.pull_request {
        let review = pr
            .review_status
            .as_deref()
            .map(|status| format!(" · {status}"))
            .unwrap_or_default();
        lines.push(format!(
            "**PR #{}:** {} · +{} −{}{}",
            pr.number, pr.status, pr.additions, pr.deletions, review
        ));
    }
    if !state.checks.is_empty() {
        let checks = state
            .checks
            .iter()
            .map(|check| {
                let icon = match check.verdict {
                    CheckVerdict::Pending => "⏳",
                    CheckVerdict::Passed => "✅",
                    CheckVerdict::Unverified => "⚠️",
                    CheckVerdict::Failed => "❌",
                };
                format!("{icon} {}", check.name)
            })
            .collect::<Vec<_>>()
            .join(" · ");
        lines.push(format!("**Checks:** {checks}"));
    }
    lines.push(format!("Started <t:{}:R>", state.started_at));
    if let Some(completed_at) = state.completed_at {
        lines.push(format!("Finished <t:{completed_at}:R>"));
    }

    let footer = format!("-# {}", state.subject_uri);
    let body_limit = 2000usize.saturating_sub(footer.chars().count() + 2);
    let body = truncate_with_ellipsis(&lines.join("\n"), body_limit);
    format!("{body}\n\n{footer}")
}

fn resolved_question_edit(message: &ResolvedQuestionMessage) -> EditMessage {
    let mut outcome = message.receipt.clone();
    if let Some(surface) = message.answering_surface.as_deref() {
        outcome.push_str(" via ");
        outcome.push_str(surface);
    }
    let outcome = truncate_with_ellipsis(&outcome, 2000);
    let question_limit = 2000usize.saturating_sub(outcome.chars().count() + 2);
    let question = truncate_with_ellipsis(&message.original_text, question_limit);
    let content = if question.is_empty() {
        outcome
    } else {
        format!("{question}\n\n{outcome}")
    };
    EditMessage::new().content(content).components(Vec::new())
}

struct RenderedAsk {
    text: String,
    components: Vec<CreateActionRow>,
}

/// The create-message body for a rendered ask, as a native reply to `reply_to`
/// when one is given. A deleted original still sends, as a plain message.
fn create_message(
    rendered: RenderedAsk,
    channel: ChannelId,
    reply_to: Option<MessageId>,
) -> CreateMessage {
    let message = CreateMessage::new()
        .content(rendered.text)
        .components(rendered.components);
    match reply_to {
        Some(id) => message
            .reference_message(MessageReference::from((channel, id)).fail_if_not_exists(false)),
        None => message,
    }
}

fn render_ask(header: &str, ask: &OutboundAsk) -> RenderedAsk {
    let (body, buttons) = match ask {
        OutboundAsk::Question {
            question_index,
            text,
            options,
            ..
        } => {
            let fallback = options.len() > 25;
            let body = question_body(text, options, fallback);
            let buttons = if !fallback {
                options
                    .iter()
                    .enumerate()
                    .map(|(index, option)| {
                        CreateButton::new(format!("q:{question_index}:{index}"))
                            .label(truncate_chars(&option.label, 80))
                            .style(ButtonStyle::Primary)
                    })
                    .collect()
            } else {
                Vec::new()
            };
            (body, buttons)
        }
        OutboundAsk::Permission { summary, .. } => (
            summary.clone(),
            vec![
                CreateButton::new("p:approve")
                    .label("Approve")
                    .style(ButtonStyle::Success),
                CreateButton::new("p:deny")
                    .label("Deny")
                    .style(ButtonStyle::Danger),
            ],
        ),
        OutboundAsk::Notify { text } => (text.clone(), Vec::new()),
    };
    let text = compose_text(header, &body);
    let components = buttons
        .chunks(5)
        .map(|row| CreateActionRow::Buttons(row.to_vec()))
        .collect();
    RenderedAsk { text, components }
}

fn question_body(text: &str, options: &[super::AskOption], fallback: bool) -> String {
    let base = if fallback {
        let choices = options
            .iter()
            .enumerate()
            .map(|(index, option)| format!("{}. {}", index + 1, option.label))
            .collect::<Vec<_>>()
            .join("\n");
        format!("{text}\n\nReply with an option number:\n{choices}")
    } else {
        text.to_string()
    };

    let reserved_base = base.chars().count().min(200);
    let mut legend_overhead = 2;
    let mut accepted_descriptions = 0;
    let described = options
        .iter()
        .filter_map(|option| {
            option
                .description
                .as_deref()
                .map(str::trim)
                .filter(|description| !description.is_empty())
                .map(|description| {
                    (
                        format!("**{}** — ", truncate_with_ellipsis(&option.label, 40)),
                        description,
                    )
                })
        })
        .take_while(|(prefix, _)| {
            let separator = usize::from(legend_overhead > 2);
            let entry_overhead = separator + prefix.chars().count();
            let description_count = accepted_descriptions + 1;
            if reserved_base + legend_overhead + entry_overhead + description_count > 2000 {
                return false;
            }
            legend_overhead += entry_overhead;
            accepted_descriptions = description_count;
            true
        })
        .collect::<Vec<_>>();
    if described.is_empty() {
        return base;
    }

    let minimum_description_budget = described.len();
    let base = truncate_with_ellipsis(
        &base,
        2000usize.saturating_sub(legend_overhead + minimum_description_budget),
    );
    let mut description_budget = 2000 - base.chars().count() - legend_overhead;
    let mut legend = Vec::with_capacity(described.len());
    for (index, (prefix, description)) in described.iter().enumerate() {
        let remaining_descriptions = described.len() - index;
        let limit = description_budget / remaining_descriptions;
        let description = truncate_with_ellipsis(description, limit);
        description_budget = description_budget.saturating_sub(description.chars().count());
        legend.push(format!("{prefix}{description}"));
    }

    format!("{base}\n\n{}", legend.join("\n"))
}

fn truncate_with_ellipsis(value: &str, limit: usize) -> String {
    let length = value.chars().count();
    if length <= limit {
        return value.to_string();
    }
    match limit {
        0 => String::new(),
        1 => "…".into(),
        _ => format!("{}…", value.chars().take(limit - 1).collect::<String>()),
    }
}

fn compose_text(header: &str, body: &str) -> String {
    let body = truncate_chars(body, 2000);
    let separator = "\n\n";
    let body_len = body.chars().count();
    if header.trim().is_empty() || body_len + separator.chars().count() >= 2000 {
        return body;
    }
    let remaining = 2000 - body_len - separator.chars().count();
    let header = truncate_chars(header, remaining);
    format!("{header}{separator}{body}")
}

fn truncate_chars(value: &str, limit: usize) -> String {
    value.chars().take(limit).collect()
}

fn map_message(
    message: &Message,
    guild_id: GuildId,
    allowed: &HashSet<UserId>,
) -> Option<InboundEvent> {
    if message.author.bot || message.guild_id != Some(guild_id) {
        return None;
    }
    let channel_id = message.channel_id;
    let conversation = format!("discord:{guild_id}/{channel_id}");
    let sender = message.author.id.to_string();
    let text = message.content.clone();
    let message_guid = Some(scoped_message_id(channel_id, message.id));
    if !allowed.contains(&message.author.id) {
        return Some(InboundEvent::Rejected {
            conversation,
            sender,
            text,
            message_guid,
        });
    }
    match message.referenced_message.as_ref() {
        Some(reply) => Some(InboundEvent::Reply {
            conversation,
            bound_guid: scoped_message_id(channel_id, reply.id),
            sender,
            text,
            message_guid,
        }),
        None => Some(InboundEvent::Bare {
            conversation,
            sender,
            text,
            message_guid,
        }),
    }
}

fn map_component(
    component: &serenity::all::ComponentInteraction,
    guild_id: GuildId,
    allowed: &HashSet<UserId>,
) -> Option<InboundEvent> {
    if component.guild_id != Some(guild_id) {
        return None;
    }
    let channel_id = component.channel_id;
    let conversation = format!("discord:{guild_id}/{channel_id}");
    if !allowed.contains(&component.user.id) {
        return Some(InboundEvent::Rejected {
            conversation,
            sender: component.user.id.to_string(),
            text: "Rejected Discord button interaction".into(),
            message_guid: None,
        });
    }
    let (option_id, option_text) = component_option(&component.data.custom_id, &component.message)?;
    Some(InboundEvent::Selection {
        conversation,
        bound_guid: scoped_message_id(channel_id, component.message.id),
        sender: component.user.id.to_string(),
        option_id,
        option_text,
        selected: true,
    })
}

fn component_option(data: &str, message: &Message) -> Option<(String, String)> {
    if let Some(value) = data.strip_prefix("p:") {
        return match value {
            "approve" => Some(("approve".into(), "Approve".into())),
            "deny" => Some(("deny".into(), "Deny".into())),
            _ => None,
        };
    }
    let index = data
        .strip_prefix("q:")?
        .rsplit(':')
        .next()?
        .parse::<usize>()
        .ok()?;
    let label = message
        .components
        .iter()
        .flat_map(|row| &row.components)
        .find_map(|component| match component {
            serenity::all::ActionRowComponent::Button(button)
                if matches!(&button.data, serenity::all::ButtonKind::NonLink { custom_id, .. } if custom_id == data) =>
            {
                button.label.clone()
            }
            _ => None,
        })?;
    Some((index.to_string(), label))
}

fn gateway_error(error: &str) -> String {
    if error.contains("4014") || error.to_ascii_lowercase().contains("disallowed intent") {
        "Discord rejected the gateway intents (4014). Enable MESSAGE CONTENT on the Bot page in the Discord developer portal.".into()
    } else {
        format!("Discord gateway failed: {error}")
    }
}

fn parse_channel(value: &str) -> Result<ChannelId, String> {
    value
        .parse::<u64>()
        .map(ChannelId::new)
        .map_err(|_| format!("invalid Discord channel id: {value}"))
}

fn scoped_message_id(channel_id: ChannelId, message_id: MessageId) -> String {
    format!("{}:{}", channel_id.get(), message_id.get())
}

fn parse_message(value: &str, channel_id: ChannelId) -> Result<MessageId, String> {
    let (bound_channel, message) = value
        .split_once(':')
        .ok_or_else(|| format!("invalid Discord message id: {value}"))?;
    if parse_channel(bound_channel)? != channel_id {
        return Err(format!(
            "Discord message belongs to another channel: {bound_channel}"
        ));
    }
    message
        .parse::<u64>()
        .map(MessageId::new)
        .map_err(|_| format!("invalid Discord message id: {value}"))
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(author: u64, channel: u64, content: &str) -> Message {
        serde_json::from_value(serde_json::json!({
            "id": "10", "guild_id": "1", "channel_id": channel.to_string(), "author": {
                "id": author.to_string(), "username": "operator", "discriminator": "0001",
                "avatar": null, "bot": false, "public_flags": 0
            }, "content": content, "timestamp": "2026-01-01T00:00:00+00:00",
            "edited_timestamp": null, "tts": false, "mention_everyone": false,
            "mentions": [], "mention_roles": [], "attachments": [], "embeds": [],
            "pinned": false, "type": 0, "components": []
        }))
        .unwrap()
    }

    #[test]
    fn renders_asks_with_buttons_and_discord_limit() {
        let rendered = render_ask(
            &"h".repeat(1995),
            &OutboundAsk::Permission {
                request_id: "r".into(),
                summary: "Run?".into(),
            },
        );
        assert_eq!(rendered.text.chars().count(), 2000);
        let CreateActionRow::Buttons(buttons) = &rendered.components[0] else {
            panic!()
        };
        assert_eq!(buttons.len(), 2);

        let question = render_ask(
            "Context",
            &OutboundAsk::Question {
                prompt_id: "p".into(),
                question_index: 2,
                text: "Choose".into(),
                options: vec![super::super::AskOption {
                    label: "One".into(),
                    description: None,
                }],
            },
        );
        assert_eq!(question.text, "Context\n\nChoose");
        let CreateActionRow::Buttons(buttons) = &question.components[0] else {
            panic!()
        };
        assert_eq!(
            serde_json::to_value(&buttons[0]).unwrap()["custom_id"],
            "q:2:0"
        );
    }

    #[test]
    fn renders_question_option_descriptions_as_a_bounded_legend() {
        let render = |descriptions: Vec<Option<String>>| {
            render_ask(
                "",
                &OutboundAsk::Question {
                    prompt_id: "p".into(),
                    question_index: 0,
                    text: "Choose".into(),
                    options: descriptions
                        .into_iter()
                        .enumerate()
                        .map(|(index, description)| super::super::AskOption {
                            label: format!("Option {}", index + 1),
                            description,
                        })
                        .collect(),
                },
            )
        };

        let described = render(vec![
            Some("Start the flagship now".into()),
            None,
            Some("Un-park the docs work".into()),
        ]);
        assert_eq!(
            described.text,
            "Choose\n\n**Option 1** — Start the flagship now\n**Option 3** — Un-park the docs work"
        );

        let simple = render(vec![None, Some("   ".into())]);
        assert_eq!(simple.text, "Choose");

        let long = render(vec![Some("x".repeat(2500))]);
        assert_eq!(long.text.chars().count(), 2000);
        assert!(long.text.ends_with('…'));
        assert!(long.text.contains("\n\n**Option 1** — "));

        let crowded = render((0..25).map(|_| Some("description".repeat(20))).collect());
        assert_eq!(crowded.text.chars().count(), 2000);
        assert!(crowded.text.contains("**Option 25** — "));
        assert!(crowded.text.ends_with('…'));

        let long_question = render_ask(
            "",
            &OutboundAsk::Question {
                prompt_id: "p".into(),
                question_index: 0,
                text: "q".repeat(2500),
                options: vec![super::super::AskOption {
                    label: "A very long option label that still needs a legend".into(),
                    description: Some("The rationale remains visible".into()),
                }],
            },
        );
        assert_eq!(long_question.text.chars().count(), 2000);
        assert!(long_question
            .text
            .contains("\n\n**A very long option label"));
        assert!(long_question.text.contains("…** — "));
        assert!(long_question.text.ends_with('…'));

        let many_described = render_ask(
            "",
            &OutboundAsk::Question {
                prompt_id: "p".into(),
                question_index: 0,
                text: "Choose".into(),
                options: (0..100)
                    .map(|index| super::super::AskOption {
                        label: format!("Option {index} {}", "l".repeat(80)),
                        description: Some("description".repeat(20)),
                    })
                    .collect(),
            },
        );
        assert!(many_described.text.chars().count() <= 2000);
        assert!(many_described
            .text
            .starts_with("Choose\n\nReply with an option number:"));
        assert!(many_described.text.contains("**Option 0"));
        assert!(many_described
            .text
            .lines()
            .filter(|line| line.starts_with("**Option "))
            .all(|line| line
                .split_once(" — ")
                .is_some_and(|(_, description)| { !description.is_empty() })));
    }

    #[test]
    fn reports_every_missing_required_guild_permission() {
        assert_eq!(
            permission_degradation(DiscordGuildPermissions {
                manage_channels: false,
                manage_threads: false,
                manage_messages: false,
                send_messages_in_threads: false,
            }),
            Some("Discord bot is missing required guild permissions: MANAGE_CHANNELS, MANAGE_MESSAGES, MANAGE_THREADS, SEND_MESSAGES_IN_THREADS. Update the bot role in the configured guild.".into())
        );
        assert_eq!(
            permission_degradation(DiscordGuildPermissions {
                manage_channels: true,
                manage_threads: true,
                manage_messages: true,
                send_messages_in_threads: true,
            }),
            None
        );
    }

    #[test]
    fn accepts_dynamic_channels_only_within_the_configured_guild() {
        let provider = DiscordProvider::new("token", 1, [7]);
        assert_eq!(
            provider.conversation_channel("discord:1/99").unwrap(),
            ChannelId::new(99)
        );
        assert!(provider
            .conversation_channel("discord:2/99")
            .unwrap_err()
            .contains("not configured guild 1"));
        assert!(provider.conversation_channel("discord:99").is_err());
        assert!(provider.conversation_channel("telegram:99").is_err());
    }

    #[test]
    fn advertises_and_renders_bounded_state_cards_with_a_recovery_marker() {
        use super::super::state_card::{
            AgentCardState, AgentPhase, CheckState, CheckVerdict, PullRequestState, TodoProgress,
        };

        let provider = DiscordProvider::new("token", 1, [7]);
        assert!(provider.capabilities().state_cards);
        let rendered = render_state_card(&AgentCardState {
            subject_uri: "cairn://p/cairn/4524/1/builder".into(),
            agent_name: "Builder".into(),
            phase: AgentPhase::WaitingForUser,
            started_at: 1_787_428_800,
            completed_at: None,
            active_todo: Some("Finish provider integration".into()),
            todos: TodoProgress {
                completed: 2,
                total: 3,
            },
            pull_request: Some(PullRequestState {
                number: 99,
                status: "open".into(),
                additions: 42,
                deletions: 7,
                review_status: Some("review ready".into()),
            }),
            checks: vec![
                CheckState {
                    name: "lint".into(),
                    verdict: CheckVerdict::Passed,
                },
                CheckState {
                    name: "coverage".into(),
                    verdict: CheckVerdict::Unverified,
                },
                CheckState {
                    name: "tests".into(),
                    verdict: CheckVerdict::Failed,
                },
            ],
        });
        assert!(rendered.contains("**Builder** · Waiting for you"));
        assert!(rendered.contains("**Todos:** 2/3 complete"));
        assert!(rendered.contains("⚠️ coverage"));
        assert!(rendered.contains("**PR #99:** open · +42 −7 · review ready"));
        assert!(rendered.contains("✅ lint · ⚠️ coverage · ❌ tests"));
        assert!(rendered.ends_with("-# cairn://p/cairn/4524/1/builder"));
        assert!(rendered.chars().count() <= 2000);
    }

    /// A reply carries Discord's message reference, set not to fail when the
    /// original is gone; a plain send carries none.
    #[test]
    fn a_reply_references_its_original_in_the_create_message_body() {
        let notify = OutboundAsk::Notify { text: "hi".into() };
        let channel = ChannelId::new(2);
        let reply = serde_json::to_value(create_message(
            render_ask("", &notify),
            channel,
            Some(parse_message("2:3", channel).unwrap()),
        ))
        .unwrap();
        assert_eq!(reply["message_reference"]["message_id"], "3", "{reply}");
        assert_eq!(reply["message_reference"]["channel_id"], "2", "{reply}");
        assert_eq!(
            reply["message_reference"]["fail_if_not_exists"], false,
            "{reply}"
        );
        let plain =
            serde_json::to_value(create_message(render_ask("", &notify), channel, None)).unwrap();
        assert!(plain.get("message_reference").is_none(), "{plain}");
        assert!(parse_message("9:3", channel).is_err());
    }

    #[test]
    fn resolved_question_edit_shows_the_answer_and_removes_buttons() {
        let edit = serde_json::to_value(resolved_question_edit(&ResolvedQuestionMessage {
            conversation: "discord:1/2".into(),
            provider_guid: "2:3".into(),
            caption_guid: None,
            sent_at: 0,
            original_text: "Which day?".into(),
            answer: Some("Docs day".into()),
            answering_surface: Some("app".into()),
            multi_select: false,
            receipt: "✓ answered: Docs day".into(),
        }))
        .unwrap();
        assert_eq!(
            edit["content"],
            "Which day?\n\n✓ answered: Docs day via app"
        );
        assert_eq!(edit["components"], serde_json::json!([]));
    }

    #[test]
    fn maps_allowlisted_messages_and_component_options() {
        let allowed = HashSet::from([UserId::new(7)]);
        let bare = message(7, 99, "hello");
        assert_eq!(
            map_message(&bare, GuildId::new(1), &allowed),
            Some(InboundEvent::Bare {
                conversation: "discord:1/99".into(),
                sender: "7".into(),
                text: "hello".into(),
                message_guid: Some("99:10".into()),
            })
        );
        assert_eq!(
            map_message(&message(8, 99, "ignored"), GuildId::new(1), &allowed),
            Some(InboundEvent::Rejected {
                conversation: "discord:1/99".into(),
                sender: "8".into(),
                text: "ignored".into(),
                message_guid: Some("99:10".into()),
            })
        );
        let mut reply = serde_json::to_value(message(7, 99, "re")).unwrap();
        reply["id"] = "11".into();
        reply["referenced_message"] = serde_json::to_value(message(7, 99, "hello")).unwrap();
        assert_eq!(
            map_message(
                &serde_json::from_value(reply).unwrap(),
                GuildId::new(1),
                &allowed
            ),
            Some(InboundEvent::Reply {
                conversation: "discord:1/99".into(),
                bound_guid: "99:10".into(),
                sender: "7".into(),
                text: "re".into(),
                message_guid: Some("99:11".into()),
            })
        );
        assert_eq!(map_message(&bare, GuildId::new(2), &allowed), None);

        let mut selected = serde_json::to_value(message(7, 99, "Choose")).unwrap();
        selected["components"] = serde_json::json!([{
            "type": 1,
            "components": [{
                "type": 2,
                "style": 1,
                "label": "Two",
                "custom_id": "q:2:1",
                "disabled": false
            }]
        }]);
        let selected: Message = serde_json::from_value(selected).unwrap();
        assert_eq!(
            component_option("q:2:1", &selected),
            Some(("1".into(), "Two".into()))
        );
        assert_eq!(
            component_option("p:approve", &selected),
            Some(("approve".into(), "Approve".into()))
        );
        assert_eq!(
            component_option("p:deny", &selected),
            Some(("deny".into(), "Deny".into()))
        );
    }

    #[test]
    fn preserves_ask_body_and_enforces_component_limits() {
        let rendered = render_ask(
            &"context".repeat(400),
            &OutboundAsk::Permission {
                request_id: "r".into(),
                summary: "The permission body must remain visible".into(),
            },
        );
        assert!(rendered
            .text
            .ends_with("The permission body must remain visible"));
        assert_eq!(rendered.text.chars().count(), 2000);

        for body_len in [1998, 1999, 2000] {
            let body = "b".repeat(body_len);
            let composed = compose_text("context", &body);
            assert_eq!(composed, body);
            assert_eq!(composed.chars().count(), body_len);
        }

        let options = (0..26)
            .map(|index| super::super::AskOption {
                label: format!("Option {index} {}", "x".repeat(100)),
                description: None,
            })
            .collect();
        let fallback = render_ask(
            "",
            &OutboundAsk::Question {
                prompt_id: "p".into(),
                question_index: 0,
                text: "Choose".into(),
                options,
            },
        );
        assert!(fallback.components.is_empty());
        assert!(fallback.text.contains("Reply with an option number"));

        let buttons = render_ask(
            "",
            &OutboundAsk::Question {
                prompt_id: "p".into(),
                question_index: 0,
                text: "Choose".into(),
                options: vec![super::super::AskOption {
                    label: "x".repeat(100),
                    description: None,
                }],
            },
        );
        let CreateActionRow::Buttons(buttons) = &buttons.components[0] else {
            panic!()
        };
        assert_eq!(
            serde_json::to_value(&buttons[0]).unwrap()["label"]
                .as_str()
                .unwrap()
                .chars()
                .count(),
            80
        );
    }

    #[test]
    fn explains_disallowed_message_content_intent() {
        assert!(gateway_error("gateway closed with code 4014").contains("Enable MESSAGE CONTENT"));
    }
}
