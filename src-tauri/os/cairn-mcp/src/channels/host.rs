//! Provider supervision, operator entry points, and channel status projection.

use super::{discord_surfaces, imessage, router, state_card};
use cairn_channels::{
    address, discord, telegram, ChannelHealth, ChannelLiveness, ChannelProvider, OperatorPresence,
};
use cairn_core::channels::{
    admission_state, ambient_consuming_routes, clear_admission_state, discord_admission_wake,
    discord_surface_wake, held_asks, imessage_admission_wake, install_runtime, ledger,
    operator_presence, operator_presence_mode, remove_runtime, router_blocker, running_runtime,
    set_admission_state, set_router_blocker, submission, supervise_admission,
    telegram_admission_wake, telegram_identity_error, wake_discord_surfaces, OperatorPresenceMode,
};
use serde::Serialize;
use std::sync::Arc;
use std::time::{Duration, Instant};

const ADMISSION_RETRY_INTERVAL: Duration = Duration::from_secs(2);
const SESSION_RESUME_WINDOW: Duration = Duration::from_secs(5 * 60);

fn channel_token_error(
    channel: &str,
    token: &Result<Option<cairn_core::security::BrokeredSecret>, String>,
) -> Option<String> {
    match token {
        Err(error) => Some(error.clone()),
        Ok(None) => Some(format!(
            "{channel} channel token is missing from the keychain"
        )),
        Ok(Some(_)) => None,
    }
}

#[cfg(test)]
#[test]
fn channel_token_validation_preserves_unavailability() {
    for channel in ["Discord", "Telegram"] {
        let error = "Keychain unavailable: unlock the login keychain".to_string();
        assert_eq!(
            channel_token_error(channel, &Err(error.clone())),
            Some(error)
        );
    }
}

#[derive(Default)]
struct SessionContinuity {
    config: Option<Vec<u8>>,
    downtime_started: Option<Instant>,
    running_since: Option<Instant>,
}

/// How far back a pin failure still describes the bridge. Pinning is attempted
/// once per card, so an unrecovered failure has to age out on its own.
const PIN_FAILURE_WINDOW: i64 = 7 * 24 * 60 * 60;

fn discord_pin_degradation(failure: &state_card::PinFailure) -> String {
    let channel = failure
        .conversation
        .parse::<address::ConversationAddress>()
        .ok()
        .and_then(|address| match address.destination() {
            address::ConversationDestination::Discord { channel_id, .. } => Some(*channel_id),
            _ => None,
        })
        .map_or_else(|| failure.conversation.clone(), |id| id.to_string());
    let detail = failure
        .error
        .strip_prefix("could not pin Discord message: ")
        .unwrap_or(&failure.error);
    let target = &failure.target_uri;
    format!(
        "Cards are not being pinned: {detail} in Discord channel {channel} ({target}). Grant the bot MANAGE_MESSAGES on that channel and its parent category; cards keep updating unpinned meanwhile."
    )
}

fn add_degradation(
    state: &'static str,
    detail: Option<String>,
    degradation: Option<String>,
) -> (&'static str, Option<String>) {
    let Some(degradation) = degradation else {
        return (state, detail);
    };
    match state {
        "bridgeUp" => ("degraded", Some(degradation)),
        "degraded" => (
            "degraded",
            Some(match detail {
                Some(detail) => format!("{detail} {degradation}"),
                None => degradation,
            }),
        ),
        _ => (state, detail),
    }
}

impl SessionContinuity {
    fn boundary<T: Serialize>(&mut self, config: &T, now: Instant) -> router::SessionBoundary {
        let config = serde_json::to_vec(config).expect("channel config serializes");
        let boundary = match (&self.config, self.downtime_started) {
            (Some(previous), Some(started))
                if previous == &config && now.duration_since(started) <= SESSION_RESUME_WINDOW =>
            {
                router::SessionBoundary::Resumed
            }
            _ => router::SessionBoundary::Fresh,
        };
        if self.config.as_ref() != Some(&config) {
            self.config = Some(config);
            self.downtime_started = None;
        }
        self.running_since = Some(now);
        boundary
    }

    fn stopped(&mut self, now: Instant) {
        self.downtime_started.get_or_insert(now);
        self.running_since = None;
    }

    fn observe_running(&mut self, now: Instant) {
        if self
            .running_since
            .is_some_and(|started| now.duration_since(started) > SESSION_RESUME_WINDOW)
        {
            self.downtime_started = None;
        }
    }

    fn disabled(&mut self) {
        *self = Self::default();
    }
}

pub async fn ensure_discord_thread_surface(
    db: &cairn_core_base::storage::LocalDb,
    guild_id: u64,
    project_id: &str,
    thread_name: &str,
) -> Result<(), String> {
    let project = cairn_core_base::projects::crud::get_db(db, project_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("Project not found after thread creation: {project_id}"))?;
    let target =
        cairn_uri::build_thread_uri(&project.key, &cairn_uri::ThreadHome::top(thread_name));
    let now = chrono::Utc::now().timestamp();
    discord_surfaces::ensure_thread_surface(db, guild_id, &project.key, &target, now).await?;
    discord_surfaces::ensure_ambient_surface(db, guild_id, &project.key, now).await?;
    wake_discord_surfaces();
    Ok(())
}

pub async fn configured_conversations_json(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
) -> serde_json::Value {
    serde_json::to_value(orch.resources().configured_conversations(orch).await)
        .expect("conversation rows serialize")
}

/// The verified desktop operator reading a resource under `cairn://channels`.
/// Callers must already have checked the desktop operator credential: this is
/// the one door that reads the channels tree as the operator.
pub async fn read_as_operator(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    target: &str,
) -> Result<String, String> {
    orch.resources().operator_read(orch, target).await
}

/// The verified desktop operator writing under `cairn://channels` (the purpose
/// patch). Callers must already have checked the desktop operator credential.
pub async fn write_as_operator(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    target: &str,
    mode: &str,
    payload: Option<serde_json::Value>,
) -> Result<String, String> {
    let mode: cairn_core::internal::callback::types::ChangeMode =
        serde_json::from_value(serde_json::Value::String(mode.to_string()))
            .map_err(|_| format!("'{mode}' is not a write mode"))?;
    orch.resources()
        .operator_write(orch, target, mode, payload)
        .await
}

/// The operator's `agent_text` toggle on one binding. Callers must already have
/// established operator authority; see `resources::channels::set_agent_text`.
pub async fn set_conversation_agent_text(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    conversation: &str,
    target: &str,
    granted: bool,
) -> Result<(), String> {
    cairn_core::internal::resource_support::channels::set_agent_text(
        &orch.db.local,
        conversation,
        target,
        granted,
    )
    .await
}

async fn supervise_discord(orch: cairn_core::internal::orchestrator::Orchestrator) {
    let mut continuity = SessionContinuity::default();
    loop {
        let config = cairn_core::config::settings::load_settings(&orch.config_dir)
            .channels
            .discord;
        if !config.enabled {
            continuity.disabled();
            clear_admission_state("discord");
            tokio::select! {
                () = discord_admission_wake().notified() => {},
                () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {},
            }
            continue;
        }
        let error = if config.guild_id.trim().is_empty() {
            Some("Discord channel requires a guild ID".to_string())
        } else if config.guild_id.parse::<u64>().is_err() {
            Some("Discord guild ID must be an unsigned integer".to_string())
        } else if config.allow_from.is_empty() {
            Some("Discord channel requires at least one allowed user ID".to_string())
        } else {
            None
        };
        let allowed = config
            .allow_from
            .iter()
            .map(|id| id.parse::<u64>())
            .collect::<Result<Vec<_>, _>>();
        let token = cairn_core::security::broker::web_provider_key(
            "channel/discord",
            "BOT_TOKEN",
            "connect the Discord channel",
        );
        let validation = error
            .or_else(|| {
                allowed
                    .as_ref()
                    .err()
                    .map(|_| "Discord allowlist entries must be numeric user IDs".to_string())
            })
            .or_else(|| channel_token_error("Discord", &token));
        if let Some(error) = validation {
            set_admission_state("discord", Some(("stopped", error)));
            tokio::select! {
                () = discord_admission_wake().notified() => {},
                () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {},
            }
            continue;
        }
        // The provider builds its client on the shared TLS config; wait for
        // the boot-time root load here rather than inside the constructor.
        cairn_tls::ready().await;
        let provider = discord::DiscordProvider::new(
            token.unwrap().unwrap().expose().to_string(),
            config
                .guild_id
                .parse::<u64>()
                .expect("validated Discord guild ID"),
            allowed.unwrap(),
        );
        install_runtime("discord", provider.clone());
        clear_admission_state("discord");
        set_router_blocker("discord", None);
        let (mut gateway, gateway_shutdown) = match provider.start().await {
            Ok(gateway) => gateway,
            Err(error) => {
                set_admission_state("discord", Some(("stopped", error)));
                remove_runtime("discord");
                tokio::time::sleep(ADMISSION_RETRY_INTERVAL).await;
                continue;
            }
        };
        let boundary = continuity.boundary(&config, Instant::now());
        let mut tasks = router::spawn(
            orch.clone(),
            provider.clone(),
            "discord",
            config.guild_id.clone(),
            config.route.clone(),
            config.inbound_capabilities,
            boundary,
        );
        let surface_orch = orch.clone();
        let surface_provider: Arc<dyn discord::DiscordApi> = provider.clone();
        let card_provider: Arc<dyn ChannelProvider> = provider.clone();
        tasks.push(cairn_common::task::spawn(async move {
            loop {
                let now = chrono::Utc::now().timestamp();
                for db in surface_orch.db.all_dbs().await {
                    if let Err(error) = discord_surfaces::ensure_ambient_homes(&db, now).await {
                        log::warn!("could not ensure Discord ambient channels: {error}");
                    }
                    let reconciler = discord_surfaces::DiscordSurfaceReconciler::with_binding_db(
                        db.clone(),
                        surface_orch.db.local.clone(),
                        surface_provider.clone(),
                    );
                    if let Err(error) = reconciler.reconcile_due(now).await {
                        log::warn!("Discord surface reconciliation failed: {error}");
                    }
                    let card_sweep = Instant::now();
                    if let Err(error) = state_card::reconcile_discord_cards(
                        &db,
                        &surface_orch.db.local,
                        card_provider.as_ref(),
                        now,
                    )
                    .await
                    {
                        log::warn!("Discord state-card reconciliation failed: {error}");
                    }
                    log::debug!("Discord state-card sweep took {:?}", card_sweep.elapsed());
                }
                tokio::select! {
                    () = discord_surface_wake().notified() => {},
                    () = tokio::time::sleep(Duration::from_secs(30)) => {},
                }
            }
        }));
        let mut gateway_finished = false;
        loop {
            tokio::select! {
                result = &mut gateway => {
                    gateway_finished = true;
                    if let Ok(Err(error)) = result {
                        set_admission_state("discord", Some(("stopped", error)));
                    }
                    break;
                }
                () = discord_admission_wake().notified() => break,
                () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {
                    continuity.observe_running(Instant::now());
                    let current = cairn_core::config::settings::load_settings(&orch.config_dir).channels.discord;
                    if current != config { break; }
                }
            }
        }
        if !gateway_finished {
            gateway_shutdown.shutdown().await;
            let _ = gateway.await;
        }
        for task in tasks.drain(..) {
            task.abort();
        }
        remove_runtime("discord");
        submission::unregister("discord");
        set_router_blocker("discord", None);
        continuity.stopped(Instant::now());
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelRuntimeStatus {
    pub provider: &'static str,
    pub state: &'static str,
    pub detail: Option<String>,
    pub feed_state: &'static str,
    pub watch_started_at: Option<i64>,
    pub last_receipt_at: Option<i64>,
    pub last_receipt_rowid: Option<i64>,
    pub unsolicited_inbound: Vec<ChannelInboundSummary>,
    pub presence_mode: OperatorPresenceMode,
    pub operator_presence: OperatorPresence,
    pub last_send_error: Option<String>,
    pub pending_count: i64,
    pub failed_count: i64,
    /// Asks this provider is deliberately NOT carrying, because a live agent
    /// watcher already holds them (CAIRN-4732). What makes "the channel went
    /// quiet because the parents are handling it" legible as something other
    /// than "the channel is broken".
    pub held_by_agent_count: i64,
    /// How long the longest-held of those has been sat on, in seconds.
    ///
    /// The count alone cannot tell a parent that is busy from one that is
    /// wedged, and liveness-only routing has no answer for the second. This is
    /// the reading an escalation bound would eventually be chosen from, which is
    /// why it ships before any bound does.
    pub oldest_held_ask_age_seconds: Option<i64>,
    /// One entry per ambient conversation of this provider: whether any route
    /// acts on its unaddressed messages. An ambient channel whose messages
    /// nothing consumes is still logged, and this is what says so.
    pub ambient: Vec<AmbientConversationStatus>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AmbientConversationStatus {
    pub project: String,
    pub conversation: String,
    /// The enabled routes whose triggers take this conversation's unaddressed
    /// messages, by id.
    pub consuming_routes: Vec<String>,
    pub detail: Option<String>,
}

async fn ambient_status(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    provider_id: &str,
) -> Vec<AmbientConversationStatus> {
    let conversations = ledger::list_ambient_conversations(&orch.db.local, provider_id)
        .await
        .unwrap_or_default();
    let mut statuses = Vec::with_capacity(conversations.len());
    for (conversation, project) in conversations {
        let (consuming_routes, detail) =
            match ambient_consuming_routes(orch, provider_id, &conversation, &project).await {
                Ok(routes) if routes.is_empty() => (
                    routes,
                    Some(format!(
                        "No route consumes this channel; messages are logged to {}/events but not routed.",
                        cairn_uri::build_project_uri(&project)
                    )),
                ),
                Ok(routes) => (routes, None),
                Err(error) => (
                    Vec::new(),
                    Some(format!("Could not read this project's routes: {error}")),
                ),
            };
        statuses.push(AmbientConversationStatus {
            project,
            conversation,
            consuming_routes,
            detail,
        });
    }
    statuses
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelInboundSummary {
    pub id: String,
    pub sender: String,
    pub text: String,
    pub received_at: i64,
}

fn classify_runtime_health(
    health: Option<ChannelHealth>,
    router_blocker: Option<String>,
) -> (&'static str, Option<String>) {
    match router_blocker {
        Some(error) => (
            "dead",
            Some(format!("blocked: backlog seal failed: {error}")),
        ),
        None => match health {
            Some(ChannelHealth::Ready) => ("bridgeUp", None),
            Some(ChannelHealth::Degraded { reason }) => ("degraded", Some(reason)),
            Some(ChannelHealth::Unavailable { reason }) if reason.contains("offline") => {
                ("executorOffline", Some(reason))
            }
            Some(ChannelHealth::Unavailable { reason }) => ("dead", Some(reason)),
            None => ("dead", Some("channel is not running".into())),
        },
    }
}

pub async fn runtime_status(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    provider_id: &'static str,
) -> ChannelRuntimeStatus {
    let runtime = running_runtime(provider_id);
    let health = runtime.as_ref().map(|provider| provider.health());
    let liveness = runtime.as_ref().map(|provider| provider.liveness());
    let operator_presence = operator_presence(
        runtime
            .as_deref()
            .map(|provider| provider as &dyn ChannelProvider),
    )
    .await;
    let presence_mode = operator_presence_mode();
    let router_blocker = router_blocker(provider_id);
    let admission = admission_state(provider_id);
    let (state, detail) = if runtime.is_none() {
        admission
            .map(|(state, detail)| (state, Some(detail)))
            .unwrap_or_else(|| classify_runtime_health(health, router_blocker))
    } else {
        classify_runtime_health(health, router_blocker)
    };
    let pin_degradation = if provider_id == "discord" {
        let since = chrono::Utc::now().timestamp() - PIN_FAILURE_WINDOW;
        state_card::latest_pin_failure(&orch.db.local, provider_id, since)
            .await
            .ok()
            .flatten()
            .map(|failure| discord_pin_degradation(&failure))
    } else {
        None
    };
    let (state, detail) = add_degradation(state, detail, pin_degradation);
    let unsolicited_inbound = ledger::list_inbound(&orch.db.local, provider_id, 50)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|record| ChannelInboundSummary {
            id: record.id,
            sender: record.sender,
            text: record.text,
            received_at: record.received_at,
        })
        .collect();
    let (last_send_error, undelivered) = ledger::outbound_status(&orch.db.local, provider_id).await;
    let held = held_asks(provider_id);
    let now = chrono::Utc::now().timestamp();
    let ambient = ambient_status(orch, provider_id).await;
    ChannelRuntimeStatus {
        provider: provider_id,
        state,
        detail,
        feed_state: feed_state(liveness, now),
        watch_started_at: liveness.and_then(|value| value.started_at),
        last_receipt_at: liveness.and_then(|value| value.last_receipt_at),
        last_receipt_rowid: liveness.and_then(|value| value.last_receipt_rowid),
        unsolicited_inbound,
        presence_mode,
        operator_presence,
        last_send_error,
        pending_count: undelivered.pending,
        failed_count: undelivered.failed,
        held_by_agent_count: held.count,
        oldest_held_ask_age_seconds: held
            .oldest_held_at
            .map(|raised| now.saturating_sub(raised).max(0)),
        ambient,
    }
}

const RECEIPT_RECENCY_SECONDS: i64 = 5 * 60;

fn feed_state(liveness: Option<ChannelLiveness>, now: i64) -> &'static str {
    let Some(liveness) = liveness else {
        return "stopped";
    };
    if !liveness.active {
        return "stopped";
    }
    match (liveness.started_at, liveness.last_receipt_at) {
        (_, Some(receipt)) if now.saturating_sub(receipt) <= RECEIPT_RECENCY_SECONDS => "receiving",
        (Some(started), None) if now.saturating_sub(started) <= RECEIPT_RECENCY_SECONDS => {
            "connected"
        }
        _ => "silent",
    }
}

/// Starts the configured external channel service on runner hosts.
pub fn spawn_configured(orch: cairn_core::internal::orchestrator::Orchestrator) {
    cairn_core::routes::spawn_attention_minter(orch.clone());
    cairn_core::routes::feedback::spawn(orch.clone());
    cairn_common::task::spawn(supervise_telegram(orch.clone()));
    cairn_common::task::spawn(supervise_discord(orch.clone()));
    cairn_common::task::spawn(async move {
        loop {
            let config = cairn_core::config::settings::load_settings(&orch.config_dir)
                .channels
                .imessage;
            if config.enabled && !config.to.trim().is_empty() {
                if let Some(name) = config.executor.as_deref() {
                    if !orch.fleet.named_executor_is_connected(name) {
                        set_admission_state(
                            "imessage",
                            Some((
                                "waitingForExecutor",
                                format!("Waiting for executor `{name}` to attach"),
                            )),
                        );
                        tokio::select! {
                            () = orch.fleet.wait_for_named_executor(name) => {},
                            () = imessage_admission_wake().notified() => {},
                            () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {},
                        }
                        continue;
                    }
                }
                supervise_admission(
                    || {
                        let config = cairn_core::config::settings::load_settings(&orch.config_dir)
                            .channels
                            .imessage;
                        (config.enabled && !config.to.trim().is_empty()).then_some(config)
                    },
                    |config| spawn_imessage(orch.clone(), config),
                    |report| {
                        set_admission_state("imessage", Some(("stopped", report.clone())));
                        log::error!("{report}")
                    },
                    || {
                        let orch = orch.clone();
                        async move {
                            let executor =
                                cairn_core::config::settings::load_settings(&orch.config_dir)
                                    .channels
                                    .imessage
                                    .executor;
                            if let Some(name) = executor.as_deref() {
                                if !orch.fleet.named_executor_is_connected(name) {
                                    tokio::select! {
                                        () = orch.fleet.wait_for_named_executor(name) => {},
                                        () = imessage_admission_wake().notified() => {},
                                        () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {},
                                    }
                                    return;
                                }
                            }
                            tokio::select! {
                                () = imessage_admission_wake().notified() => {},
                                () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {},
                            }
                        }
                    },
                )
                .await;
                clear_admission_state("imessage");
            } else {
                clear_admission_state("imessage");
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
    });
}

async fn spawn_imessage(
    orch: cairn_core::internal::orchestrator::Orchestrator,
    config: cairn_core::models::IMessageChannelConfig,
) -> Result<(), String> {
    use cairn_common::executor_protocol::{OwnerDeathPolicy, ResidencyFootprint};

    let Some(name) = config.executor.as_deref() else {
        return Err(
            "iMessage channel requires a named executor so Messages account and TCC identity are explicit; channel remains stopped"
                .into(),
        );
    };
    let executor: Arc<dyn imessage::IMessageExecutor> =
        match cairn_core::internal::fleet::service_placement::acquire_service_lease(
            &orch,
            cairn_core::internal::fleet::service_placement::ServiceIdentity {
                id: "channel-imessage",
                label: "iMessage channel",
            },
            cairn_core::internal::fleet::service_placement::named_executor(name),
            ResidencyFootprint {
                memory_bytes: 64 * 1024 * 1024,
                disk_growth_bytes: 64 * 1024 * 1024,
            },
            OwnerDeathPolicy {
                heartbeat_timeout_ms: 5 * 60 * 1000,
                reclaim_grace_ms: 60 * 1000,
            },
            // Its `imsg` helpers run unconfined (`ResidentLaunch::command`):
            // they need the Messages account and its TCC grants.
            false,
        )
        .await
        {
            Ok(lease) => {
                let lease = Arc::new(lease);
                lease.spawn_renewal();
                Arc::new(imessage::PlacedProcessExecutor::new(lease))
            }
            Err(error) => {
                return Err(format!(
                    "iMessage channel executor `{name}` is unavailable; channel remains stopped: {error}"
                ));
            }
        };
    let provider = Arc::new(imessage::IMessageProvider::new(
        executor.clone(),
        config.allow_from.clone(),
    ));
    set_admission_state("imessage", None);
    set_router_blocker("imessage", None);
    install_runtime("imessage", provider.clone());
    let health_task = provider.spawn_health_monitor();
    let watch_provider = provider.clone();
    let cursor_db = orch.db.local.clone();
    let watch_task = cairn_common::task::spawn(async move {
        loop {
            let since = ledger::get_cursor(&cursor_db, "imessage")
                .await
                .ok()
                .flatten()
                .unwrap_or(0);
            let (cursor_tx, mut cursor_rx) = tokio::sync::mpsc::channel(128);
            let mut watch = watch_provider.spawn_watch(since, cursor_tx);
            let failure = loop {
                tokio::select! {
                    rowid = cursor_rx.recv() => match rowid {
                        Some(rowid) => {
                            if let Err(error) = ledger::advance_cursor(&cursor_db, "imessage", rowid).await {
                                log::warn!("failed to persist iMessage cursor: {error}");
                            }
                        }
                        None => break watch.await,
                    },
                    result = &mut watch => break result,
                }
            };
            while let Ok(rowid) = cursor_rx.try_recv() {
                if let Err(error) = ledger::advance_cursor(&cursor_db, "imessage", rowid).await {
                    log::warn!("failed to persist iMessage cursor: {error}");
                }
            }
            match failure {
                Ok(Ok(())) => log::warn!("iMessage watch ended; restarting from durable cursor"),
                Ok(Err(error)) => {
                    log::warn!("iMessage watch failed; restarting from durable cursor: {error}")
                }
                Err(error) => log::warn!(
                    "iMessage watch task failed; restarting from durable cursor: {error}"
                ),
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
    let mut tasks = vec![health_task, watch_task];
    tasks.extend(router::spawn(
        orch.clone(),
        provider.clone(),
        "imessage",
        config.to.clone(),
        config.route.clone(),
        config.inbound_capabilities,
        router::SessionBoundary::Fresh,
    ));

    loop {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let current = cairn_core::config::settings::load_settings(&orch.config_dir)
            .channels
            .imessage;
        if current != config {
            for task in tasks {
                task.abort();
            }
            executor.shutdown().await;
            remove_runtime("imessage");
            set_router_blocker("imessage", None);
            return Ok(());
        }
    }
}

async fn supervise_telegram(orch: cairn_core::internal::orchestrator::Orchestrator) {
    let mut continuity = SessionContinuity::default();
    loop {
        let config = cairn_core::config::settings::load_settings(&orch.config_dir)
            .channels
            .telegram;
        if !config.enabled {
            continuity.disabled();
            clear_admission_state("telegram");
            tokio::select! {
                () = telegram_admission_wake().notified() => {},
                () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {},
            }
            continue;
        }
        let error = if config.chat_id.trim().is_empty() {
            Some("Telegram channel requires a chat ID".to_string())
        } else if config.chat_id.parse::<i64>().is_err() {
            Some("Telegram chat ID must be a signed integer".to_string())
        } else if config.allow_from.is_empty() {
            Some("Telegram channel requires at least one allowed user ID".to_string())
        } else {
            None
        };
        let allowed = config
            .allow_from
            .iter()
            .map(|id| id.parse::<u64>())
            .collect::<Result<Vec<_>, _>>();
        let token = cairn_core::security::broker::web_provider_key(
            "channel/telegram",
            "BOT_TOKEN",
            "connect the Telegram channel",
        );
        let validation = error
            .or_else(|| {
                allowed
                    .as_ref()
                    .err()
                    .map(|_| "Telegram allowlist entries must be numeric user IDs".to_string())
            })
            .or_else(|| channel_token_error("Telegram", &token))
            .or_else(|| {
                telegram_identity_error(
                    &config.chat_id,
                    &config.allow_from,
                    token
                        .as_ref()
                        .expect("validated token lookup")
                        .as_ref()?
                        .expose(),
                )
            });
        if let Some(error) = validation {
            set_admission_state("telegram", Some(("stopped", error)));
            tokio::select! {
                () = telegram_admission_wake().notified() => {},
                () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {},
            }
            continue;
        }
        let chat_id = config
            .chat_id
            .parse::<i64>()
            .expect("validated Telegram chat ID");
        // The provider builds its client on the shared TLS config; wait for
        // the boot-time root load here rather than inside the constructor.
        cairn_tls::ready().await;
        let provider = telegram::TelegramProvider::new(
            token.unwrap().unwrap().expose().to_string(),
            chat_id,
            allowed.unwrap(),
        );
        install_runtime("telegram", provider.clone());
        clear_admission_state("telegram");
        set_router_blocker("telegram", None);
        let mut tasks = router::spawn(
            orch.clone(),
            provider.clone(),
            "telegram",
            config.chat_id.clone(),
            config.route.clone(),
            config.inbound_capabilities,
            continuity.boundary(&config, Instant::now()),
        );
        let mut polling = provider.start();
        let mut polling_finished = false;
        loop {
            tokio::select! {
                result = &mut polling => {
                    polling_finished = true;
                    log::warn!("Telegram polling stopped: {result:?}");
                    break;
                }
                () = telegram_admission_wake().notified() => {
                    break;
                }
                () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {
                    continuity.observe_running(Instant::now());
                    let current = cairn_core::config::settings::load_settings(&orch.config_dir).channels.telegram;
                    if current != config { break; }
                }
            }
        }
        if !polling_finished {
            polling.abort();
            let _ = polling.await;
        }
        for task in tasks.drain(..) {
            task.abort();
        }
        remove_runtime("telegram");
        submission::unregister("telegram");
        set_router_blocker("telegram", None);
        continuity.stopped(Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pin_permission_failure_degrades_ready_discord_with_channel_guidance() {
        let detail = discord_pin_degradation(&state_card::PinFailure {
            conversation: "discord:1/42".into(),
            target_uri: "cairn://p/cairn/4704".into(),
            error: "could not pin Discord message: Missing Permissions".into(),
        });
        let (state, detail) = add_degradation("bridgeUp", None, Some(detail));

        assert_eq!(state, "degraded");
        assert_eq!(
            detail.as_deref(),
            Some("Cards are not being pinned: Missing Permissions in Discord channel 42 (cairn://p/cairn/4704). Grant the bot MANAGE_MESSAGES on that channel and its parent category; cards keep updating unpinned meanwhile.")
        );
    }

    #[test]
    fn session_continuity_resumes_only_an_identical_short_interruption() {
        let start = Instant::now();
        let mut continuity = SessionContinuity::default();
        let config = serde_json::json!({"enabled": true, "destination": "one"});

        assert_eq!(
            continuity.boundary(&config, start),
            router::SessionBoundary::Fresh
        );
        continuity.stopped(start + Duration::from_secs(10));
        assert_eq!(
            continuity.boundary(&config, start + Duration::from_secs(20)),
            router::SessionBoundary::Resumed
        );

        continuity.stopped(start + Duration::from_secs(30));
        assert_eq!(
            continuity.boundary(
                &config,
                start + SESSION_RESUME_WINDOW + Duration::from_secs(11)
            ),
            router::SessionBoundary::Fresh
        );
    }

    #[test]
    fn session_continuity_keeps_downtime_across_failed_starts() {
        let start = Instant::now();
        let mut continuity = SessionContinuity::default();
        let config = serde_json::json!({"enabled": true});
        continuity.boundary(&config, start);
        continuity.stopped(start + Duration::from_secs(1));

        assert_eq!(
            continuity.boundary(&config, start + Duration::from_secs(2)),
            router::SessionBoundary::Resumed
        );
        continuity.stopped(start + Duration::from_secs(3));
        assert_eq!(
            continuity.boundary(
                &config,
                start + SESSION_RESUME_WINDOW + Duration::from_secs(2)
            ),
            router::SessionBoundary::Fresh
        );
    }

    #[test]
    fn config_change_and_reenable_start_fresh_sessions() {
        let start = Instant::now();
        let mut continuity = SessionContinuity::default();
        continuity.boundary(&"one", start);
        continuity.stopped(start + Duration::from_secs(1));
        assert_eq!(
            continuity.boundary(&"two", start + Duration::from_secs(2)),
            router::SessionBoundary::Fresh
        );
        continuity.disabled();
        assert_eq!(
            continuity.boundary(&"two", start + Duration::from_secs(3)),
            router::SessionBoundary::Fresh
        );
    }

    #[test]
    fn backlog_seal_failure_overrides_ready_bridge_health() {
        let (state, detail) = classify_runtime_health(
            Some(ChannelHealth::Ready),
            Some("database unavailable".into()),
        );

        assert_eq!(state, "dead");
        assert_eq!(
            detail.as_deref(),
            Some("blocked: backlog seal failed: database unavailable")
        );
    }

    #[test]
    fn feed_state_never_promotes_bridge_health_to_receipt_health() {
        let now = 1_000;
        assert_eq!(feed_state(None, now), "stopped");
        assert_eq!(
            feed_state(
                Some(ChannelLiveness {
                    active: true,
                    started_at: Some(now - 10),
                    last_receipt_at: None,
                    last_receipt_rowid: None,
                }),
                now,
            ),
            "connected"
        );
        assert_eq!(
            feed_state(
                Some(ChannelLiveness {
                    active: true,
                    started_at: Some(now - 600),
                    last_receipt_at: Some(now - 10),
                    last_receipt_rowid: Some(42),
                }),
                now,
            ),
            "receiving"
        );
        assert_eq!(
            feed_state(
                Some(ChannelLiveness {
                    active: true,
                    started_at: Some(now - 600),
                    last_receipt_at: Some(now - 301),
                    last_receipt_rowid: Some(42),
                }),
                now,
            ),
            "silent"
        );
    }
}
